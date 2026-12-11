// Package owners routes short-lived control requests to a socket's gateway.
// It does not itself accept host claims or authorize a subscription.
package owners

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalid = errors.New("cluster owners: invalid input")
	ErrOwned   = errors.New("cluster owners: socket owned by another node")
	ErrUnknown = errors.New("cluster owners: unknown socket owner")
)

type Store struct {
	conn      *redis.Client
	namespace string
}

func New(conn *redis.Client, namespace string) (*Store, error) {
	if conn == nil || !identifier(namespace, 64) {
		return nil, ErrInvalid
	}
	return &Store{conn: conn, namespace: namespace}, nil
}

// Claim reserves or refreshes one globally visible socket id. The local
// gateway must stop serving the socket before this claim expires.
func (s *Store) Claim(ctx context.Context, app, socket, node string, ttl time.Duration) error {
	if !identifier(app, 128) || !identifier(socket, 40) || !identifier(node, 128) || !validTTL(ttl) {
		return ErrInvalid
	}
	ok, err := claim.Run(ctx, s.conn, []string{s.socketKey(app, socket)}, node, ttl.Milliseconds()).Bool()
	if err != nil {
		return err
	}
	if !ok {
		return ErrOwned
	}
	return nil
}

var claim = redis.NewScript(`
local current = redis.call('GET', KEYS[1])
if current and current ~= ARGV[1] then return 0 end
redis.call('PSETEX', KEYS[1], ARGV[2], ARGV[1])
return 1
`)

type Request struct {
	ID     string          `json:"id"`
	App    string          `json:"app"`
	Socket string          `json:"socket"`
	Body   json.RawMessage `json:"body"`
}

// Send routes one authenticated host request to the current owner without
// whatever node accepted the HTTP control request becoming the owner.
func (s *Store) Send(ctx context.Context, req Request, ttl time.Duration) (owner string, err error) {
	if !validRequest(req) || !validTTL(ttl) {
		return "", ErrInvalid
	}
	data, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	socket := s.socketKey(req.App, req.Socket)
	keys := []string{socket, socket + ":r:" + req.ID}
	owner, err = route.Run(ctx, s.conn, keys, s.namespace+":control:", data, ttl.Milliseconds(), digest(data)).Text()
	if errors.Is(err, redis.Nil) {
		return "", ErrUnknown
	}
	return owner, err
}

var route = redis.NewScript(`
local owner = redis.call('GET', KEYS[1])
if not owner then return false end
if redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('HSET', KEYS[2], 'owner', owner, 'digest', ARGV[4])
  redis.call('PEXPIRE', KEYS[2], ARGV[3])
elseif redis.call('HGET', KEYS[2], 'owner') ~= owner or redis.call('HGET', KEYS[2], 'digest') ~= ARGV[4] then
  return false
end
if redis.call('HEXISTS', KEYS[2], 'ok') == 0 then
  redis.call('PUBLISH', ARGV[1] .. owner, ARGV[2])
end
return owner
`)

func (s *Store) Topic(node string) string { return s.namespace + ":control:" + node }

// Finish is called after the owner applied the existing local Register
// validation. A result from any other peer has no effect.
func (s *Store) Finish(ctx context.Context, req Request, node string, accepted bool) (bool, error) {
	if !validRequest(req) || !identifier(node, 128) {
		return false, ErrInvalid
	}
	socket := s.socketKey(req.App, req.Socket)
	key := socket + ":r:" + req.ID
	data, err := json.Marshal(req)
	if err != nil {
		return false, err
	}
	flag := "0"
	if accepted {
		flag = "1"
	}
	return finish.Run(ctx, s.conn, []string{key, socket}, node, flag, digest(data)).Bool()
}

var finish = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[1] or redis.call('GET', KEYS[2]) ~= ARGV[1] or
  redis.call('HGET', KEYS[1], 'digest') ~= ARGV[3] then return 0 end
redis.call('HSETNX', KEYS[1], 'ok', ARGV[2])
return 1
`)

func (s *Store) Result(ctx context.Context, req Request) (ready, accepted bool, err error) {
	if !validRequest(req) {
		return false, false, ErrInvalid
	}
	key := s.socketKey(req.App, req.Socket) + ":r:" + req.ID
	data, err := json.Marshal(req)
	if err != nil {
		return false, false, err
	}
	result, err := resolve.Run(ctx, s.conn, []string{key}, digest(data)).Text()
	if errors.Is(err, redis.Nil) {
		return false, false, nil
	}
	return err == nil, result == "1", err
}

var resolve = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'digest') ~= ARGV[1] then return false end
return redis.call('HGET', KEYS[1], 'ok')
`)

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *Store) socketKey(app, socket string) string {
	sum := sha256.Sum256([]byte(app + "\x00" + socket))
	return s.namespace + ":{owner:" + hex.EncodeToString(sum[:]) + "}"
}

func validRequest(req Request) bool {
	return identifier(req.ID, 64) && identifier(req.App, 128) && identifier(req.Socket, 40) &&
		len(req.Body) <= 4096 && json.Valid(req.Body)
}

func identifier(v string, maxLength int) bool {
	return v != "" && len(v) <= maxLength && !strings.ContainsAny(v, "{}:\r\n\x00")
}

func validTTL(ttl time.Duration) bool {
	return ttl >= time.Second && ttl <= time.Minute
}
