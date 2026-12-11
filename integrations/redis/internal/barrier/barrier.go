// Package barrier coordinates a fail-closed revocation acknowledgement.
// A gateway owns installation of its fence and draining its socket writes.
package barrier

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalid = errors.New("cluster barrier: invalid input")
	ErrEpoch   = errors.New("cluster barrier: topology missing or changed")
	ErrUnacked = errors.New("cluster barrier: serving node did not acknowledge")
)

type Revocation struct {
	AppID         string `json:"appId"`
	Principal     string `json:"principal"`
	SessionRef    string `json:"sessionRef"`
	MinGeneration uint64 `json:"minGeneration"`
}

type Notice struct {
	ID         string     `json:"id"`
	Revocation Revocation `json:"revocation"`
}

type Coordinator struct {
	client *redis.Client
	key    string
	epoch  string
}

func New(ctx context.Context, client *redis.Client, namespace string, quarantine time.Duration) (*Coordinator, error) {
	if client == nil || namespace == "" || len(namespace) > 64 || strings.ContainsAny(namespace, "{}:\r\n\x00") {
		return nil, ErrInvalid
	}
	if quarantine < time.Second || quarantine > time.Minute {
		return nil, ErrInvalid
	}
	c := &Coordinator{client: client, key: "{" + namespace + ":control}:"}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	result, err := bootstrap.Run(ctx, client, c.topology(), hex.EncodeToString(token[:]), quarantine.Milliseconds()).Slice()
	if err != nil {
		return nil, err
	}
	if len(result) != 2 {
		return nil, ErrEpoch
	}
	epoch, ok := result[0].(string)
	remainingMS, valid := result[1].(int64)
	if !ok || !valid || epoch == "" || remainingMS > quarantine.Milliseconds() {
		return nil, ErrEpoch
	}
	c.epoch = epoch
	if remainingMS > 0 {
		remaining := time.Duration(remainingMS * int64(time.Millisecond))
		timer := time.NewTimer(remaining + time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c, nil
}

const activeTopology = `
if redis.call('GET', KEYS[1]) ~= ARGV[1] or not redis.call('ZSCORE', KEYS[2], '') or redis.call('EXISTS', KEYS[3]) ~= 0 then
 return redis.error_reply('TOPOLOGY_CHANGED')
end
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
`

var bootstrap = redis.NewScript(`
local epoch = redis.call('GET', KEYS[1])
if not epoch or not redis.call('ZSCORE', KEYS[2], '') then
 epoch = ARGV[1]
 redis.call('SET', KEYS[1], epoch)
 redis.call('DEL', KEYS[2], KEYS[4])
 redis.call('ZADD', KEYS[2], '+inf', '')
 redis.call('SET', KEYS[3], 'reset', 'PX', ARGV[2])
end
return {epoch, redis.call('PTTL', KEYS[3])}
`)

func (c *Coordinator) topology() []string {
	return []string{c.key + "epoch", c.key + "nodes", c.key + "quarantine", c.key + "boot-id"}
}

func mapEpoch(err error) error {
	if err != nil && strings.Contains(err.Error(), "TOPOLOGY_CHANGED") {
		return ErrEpoch
	}
	return err
}

// Allocate returns a fresh decimal prefix; disjoint random epochs prevent
// deterministic ID reuse after a Redis reset.
func (c *Coordinator) Allocate(ctx context.Context) (uint64, error) {
	seq, err := allocate.Run(ctx, c.client, c.topology(), c.epoch).Int64()
	if err != nil {
		return 0, mapEpoch(err)
	}
	data := sha256.Sum256([]byte(c.epoch + ":" + strconv.FormatInt(seq, 10)))
	return binary.BigEndian.Uint64(data[:8]) | 1, nil
}

var allocate = redis.NewScript(activeTopology + `return redis.call('INCR',KEYS[4])`)

// Renew checks membership on renewal. Only a fresh local lease may join.
func (c *Coordinator) Renew(ctx context.Context, node string, ttl time.Duration, initial bool) error {
	if node == "" || len(node) > 128 || ttl < time.Second || ttl > time.Minute {
		return ErrInvalid
	}
	flag := 0
	if initial {
		flag = 1
	}
	return mapEpoch(renew.Run(ctx, c.client, c.topology(), c.epoch, node, ttl.Milliseconds(), flag).Err())
}

var renew = redis.NewScript(activeTopology + `
local expiry=redis.call('ZSCORE',KEYS[2],ARGV[2])
if ARGV[4] == '0' and (not expiry or tonumber(expiry)<=ms) then
 return redis.error_reply('TOPOLOGY_CHANGED')
end
redis.call('ZREMRANGEBYSCORE',KEYS[2],'-inf',ms)
redis.call('ZADD',KEYS[2],ms+tonumber(ARGV[3]),ARGV[2])
return 1
`)

// Begin freezes the live peer set atomically with Redis publication. No member
// of this set can be dropped from the pending set solely because it times out.
func (c *Coordinator) Begin(ctx context.Context, revocation Revocation, ttl time.Duration, initiator string) (Notice, error) {
	if initiator == "" || revocation.AppID == "" || len(revocation.AppID) > 128 || len(revocation.Principal) > 512 ||
		len(revocation.SessionRef) > 512 || (revocation.Principal != "" && revocation.SessionRef != "") ||
		ttl < time.Second || ttl > time.Minute {
		return Notice{}, ErrInvalid
	}
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return Notice{}, err
	}
	notice := Notice{ID: hex.EncodeToString(entropy[:]), Revocation: revocation}
	data, err := json.Marshal(notice)
	if err != nil {
		return Notice{}, err
	}
	keys := append(c.topology(), c.key+"pending:"+notice.ID)
	if err := mapEpoch(begin.Run(ctx, c.client, keys, c.epoch, c.Topic(), data, ttl.Milliseconds(), initiator).Err()); err != nil {
		return Notice{}, err
	}
	return notice, nil
}

var begin = redis.NewScript(activeTopology + `
redis.call('ZREMRANGEBYSCORE',KEYS[2],'-inf',ms)
if not redis.call('ZSCORE',KEYS[2],ARGV[5]) then return redis.error_reply('TOPOLOGY_CHANGED') end
local count=0
for _,node in ipairs(redis.call('ZRANGE', KEYS[2], 0, -1)) do
 if node~='' then redis.call('HSET',KEYS[5],node,1);count=count+1 end
end
redis.call('HSET',KEYS[5],'',count)
redis.call('PEXPIRE',KEYS[5],ARGV[4])
redis.call('PUBLISH',ARGV[2],ARGV[3])
return 1
`)

func (c *Coordinator) Topic() string { return c.key + "revoke" }

// Ack must be called only after the local fence is installed and all earlier
// protected writes for the affected subscription(s) are settled.
func (c *Coordinator) Ack(ctx context.Context, notice Notice, node string) error {
	if !validNoticeID(notice.ID) || node == "" || len(node) > 128 {
		return ErrInvalid
	}
	return mapEpoch(ack.Run(ctx, c.client, append(c.topology(), c.key+"pending:"+notice.ID), c.epoch, node).Err())
}

var ack = redis.NewScript(activeTopology + `
if redis.call('HDEL', KEYS[5], ARGV[2]) == 1 then
  return redis.call('HINCRBY', KEYS[5], '', -1)
end
return 0
`)

// Complete is true only for an extant barrier whose original peers all
// acknowledged. An expired or unavailable acknowledgement never returns true.
func (c *Coordinator) Complete(ctx context.Context, notice Notice) (bool, error) {
	if !validNoticeID(notice.ID) {
		return false, ErrInvalid
	}
	pending, err := complete.Run(ctx, c.client, append(c.topology(), c.key+"pending:"+notice.ID), c.epoch).Int()
	if errors.Is(err, redis.Nil) {
		return false, ErrUnacked
	}
	return pending == 0 && err == nil, mapEpoch(err)
}

var complete = redis.NewScript(activeTopology + `return redis.call('HGET',KEYS[5],'')`)

func validNoticeID(value string) bool {
	if len(value) != 32 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
