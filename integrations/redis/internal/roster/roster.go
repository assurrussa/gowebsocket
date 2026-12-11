// Package roster implements the distributed presence lease store. It does not
// authorize callers or send wire events.
package roster

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalid = errors.New("cluster presence: invalid input")
	ErrFull    = errors.New("cluster presence: roster capacity reached")
	ErrStale   = errors.New("cluster presence: lease identity changed")
)

const (
	maxUserIDBytes = 512
	maxUserInfo    = 1024
	maxLeaseID     = 128
)

type Member struct {
	ID   string          `json:"id"`
	Info json.RawMessage `json:"info"`
}

type View struct {
	Epoch    string   `json:"epoch"`
	Revision uint64   `json:"revision"`
	Members  []Member `json:"members"`
}

type Store struct {
	conn      redis.Scripter
	namespace string
	ttl       time.Duration
}

func New(conn redis.Scripter, namespace string, ttl time.Duration) (*Store, error) {
	if conn == nil || namespace == "" || len(namespace) > 64 || strings.ContainsAny(namespace, "{}\r\n") ||
		ttl < time.Second || ttl > time.Minute {
		return nil, ErrInvalid
	}
	return &Store{conn: conn, namespace: namespace, ttl: ttl}, nil
}

// Join refreshes a live socket lease without adding a second distinct member.
// If no lease exists, it admits a new one. The first tab's info stays canonical
// for the user's whole membership, matching the single-node gateway.
func (s *Store) Join(ctx context.Context, app, channel, lease string, member Member) ([]Member, error) {
	view, err := s.JoinView(ctx, app, channel, lease, member)
	return view.Members, err
}

func (s *Store) JoinView(ctx context.Context, app, channel, lease string, member Member) (View, error) {
	if !validLease(lease) || member.ID == "" || len(member.ID) > maxUserIDBytes ||
		len(member.Info) > maxUserInfo || !json.Valid(member.Info) {
		return View{}, ErrInvalid
	}
	return s.apply(ctx, app, channel, "join", lease, member)
}

func (s *Store) Leave(ctx context.Context, app, channel, lease string) ([]Member, error) {
	view, err := s.LeaveView(ctx, app, channel, lease)
	return view.Members, err
}

func (s *Store) LeaveView(ctx context.Context, app, channel, lease string) (View, error) {
	if !validLease(lease) {
		return View{}, ErrInvalid
	}
	return s.apply(ctx, app, channel, "leave", lease, Member{})
}

// RefreshView never resurrects a detached lease.
func (s *Store) RefreshView(ctx context.Context, app, channel, lease string) (View, error) {
	if !validLease(lease) {
		return View{}, ErrInvalid
	}
	return s.apply(ctx, app, channel, "renew", lease, Member{})
}

func (s *Store) Snapshot(ctx context.Context, app, channel string) ([]Member, error) {
	view, err := s.SnapshotView(ctx, app, channel)
	return view.Members, err
}

func (s *Store) SnapshotView(ctx context.Context, app, channel string) (View, error) {
	return s.apply(ctx, app, channel, "read", "", Member{})
}

func validLease(lease string) bool {
	return lease != "" && len(lease) <= maxLeaseID
}

func (s *Store) keys(app, channel string) []string {
	digest := sha256.Sum256([]byte(app + "\x00" + channel))
	prefix := s.namespace + ":{presence:" + hex.EncodeToString(digest[:]) + "}:"
	return []string{prefix + "expiry", prefix + "users", prefix + "refs", prefix + "info", prefix + "version"}
}

func (s *Store) apply(ctx context.Context, app, channel, op, lease string, member Member) (View, error) {
	if app == "" || channel == "" || len(app) > 128 || len(channel) > 200 || strings.ContainsRune(app, 0) {
		return View{}, ErrInvalid
	}
	var epoch [16]byte
	if _, err := rand.Read(epoch[:]); err != nil {
		return View{}, err
	}
	args := []any{op, lease, member.ID, string(member.Info), s.ttl.Milliseconds(), hex.EncodeToString(epoch[:])}
	values, err := transition.Run(ctx, s.conn, s.keys(app, channel), args...).StringSlice()
	if err != nil {
		return View{}, err
	}
	if len(values) == 1 {
		switch values[0] {
		case "full":
			return View{}, ErrFull
		case "stale":
			return View{}, ErrStale
		}
	}
	if len(values) < 2 || len(values)%2 != 0 || len(values) > 202 {
		return View{}, ErrInvalid
	}
	revision, err := strconv.ParseUint(values[1], 10, 64)
	if err != nil || revision == 0 || values[0] == "" {
		return View{}, ErrInvalid
	}
	view := View{Epoch: values[0], Revision: revision, Members: make([]Member, 0, (len(values)-2)/2)}
	for i := 2; i < len(values); i += 2 {
		view.Members = append(view.Members, Member{ID: values[i], Info: json.RawMessage(values[i+1])})
	}
	return view, nil
}

// Lease expirations use Redis time, rather than reconciling the clocks of
// every gateway. All keys share one Redis Cluster hash slot. Redis
// bounds the number of unique members per channel, independently of tabs.
var transition = redis.NewScript(`
local expiry, users, refs, info, version = unpack(KEYS)
local op, lease, user, profile, ttl, epoch = unpack(ARGV)
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local function remove(id)
  local previous = redis.call('HGET', users, id)
  if not previous then return end
  redis.call('ZREM', expiry, id)
  redis.call('HDEL', users, id)
  if redis.call('HINCRBY', refs, previous, -1) == 0 then
    redis.call('HDEL', refs, previous)
    redis.call('HDEL', info, previous)
  end
end
for _, dead in ipairs(redis.call('ZRANGEBYSCORE', expiry, '-inf', ms)) do
  remove(dead)
end
if op == 'join' then
  local previous = redis.call('HGET', users, lease)
  if previous and previous ~= user then return {'stale'} end
  if not previous then
    if redis.call('ZCARD', expiry) >= 10000 or
      (redis.call('HEXISTS', refs, user) == 0 and redis.call('HLEN', refs) >= 100) then
      return {'full'}
    end
    redis.call('HSET', users, lease, user)
    if redis.call('HINCRBY', refs, user, 1) == 1 then
      redis.call('HSET', info, user, profile)
    end
  end
  redis.call('ZADD', expiry, ms + tonumber(ttl), lease)
  for _, key in ipairs(KEYS) do redis.call('PEXPIRE', key, tonumber(ttl) + 1000) end
elseif op == 'renew' then
  if redis.call('HEXISTS', users, lease) == 0 then return {'stale'} end
  redis.call('ZADD', expiry, ms + tonumber(ttl), lease)
  for _, key in ipairs(KEYS) do redis.call('PEXPIRE', key, tonumber(ttl) + 1000) end
elseif op == 'leave' then
  remove(lease)
end
redis.call('HSETNX', version, 'epoch', epoch)
local revision = redis.call('HINCRBY', version, 'revision', 1)
redis.call('PEXPIRE', version, tonumber(ttl) * 2 + 1000)
local data = {redis.call('HGET', version, 'epoch'), tostring(revision)}
for _, value in ipairs(redis.call('HGETALL', info)) do table.insert(data, value) end
return data
`)
