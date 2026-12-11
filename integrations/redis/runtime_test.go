//nolint:testpackage // Detached runtime tests inspect local lease and two network gateways.
package rediscluster

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/assurrussa/gowebsocket/pusher"
	ws "github.com/fasthttp/websocket"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/integrations/redis/internal/testredis"
)

const (
	appID         = "test-app"
	appKey        = "test-key"
	secret        = "test-secret"
	protectedRoom = "private-room"
	pingEvent     = "pusher:ping"
)

type frame struct {
	Event   string `json:"event"`
	Data    string `json:"data,omitempty"`
	Channel string `json:"channel,omitempty"`
}

func TestTwoGatewayRuntime(t *testing.T) {
	ca, cb, stopRedis := testredis.Stoppable(t)
	var generation atomic.Uint64
	generation.Store(1)
	authorize := func(_ context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
		result := make([]pusher.AccessDecision, len(requests))
		g := generation.Load()
		for i := range result {
			result[i] = pusher.AccessDecision{Generation: g, Allowed: g == 1, TTL: time.Minute}
		}
		return result, nil
	}
	cfg := pusher.Config{AllowMissingOrigin: true, Apps: []pusher.App{
		{ID: appID, Key: appKey, Secret: secret, Protected: true, Authorize: authorize},
		{ID: "open-app", Key: "open-key", Secret: "open-secret"},
	}}
	a, urlA, stopA := testGateway(t, cfg, ca)
	b, urlB, _ := testGateway(t, cfg, cb)
	left, leftID := dialGateway(t, urlA, appKey)
	right, rightID := dialGateway(t, urlB, appKey)
	bind := func(r *runtime, id string) {
		require.NoError(t, r.Register(pusher.Binding{
			AppID: appID, Channel: protectedRoom, SocketID: id, Principal: "user", SessionRef: "session", Generation: 1,
		}))
	}
	bind(b, leftID)
	bind(a, rightID)
	subscribe(t, left, leftID, appKey, protectedRoom, "")
	subscribe(t, right, rightID, appKey, protectedRoom, "")
	require.NoError(t, a.server.Publish(
		t.Context(), appID, []string{protectedRoom}, pusher.Event{Name: "published", Data: `{"value":1}`}, "",
	))
	require.Equal(t, "published", readFrame(t, left).Event)
	require.Equal(t, "published", readFrame(t, right).Event)
	require.NoError(t, left.WriteJSON(frame{Event: "client-typing", Channel: protectedRoom, Data: `{"typing":true}`}))
	require.Equal(t, "client-typing", readFrame(t, right).Event)
	require.NoError(t, left.WriteJSON(frame{Event: pingEvent}))
	require.Equal(t, "pusher:pong", readFrame(t, left).Event)

	sameInfo := `{"user_id":"same","user_info":{"name":"Common"}}`
	otherInfo := `{"user_id":"other","user_info":{"name":"Other"}}`
	first, id1 := dialGateway(t, urlA, "open-key")
	second, id2 := dialGateway(t, urlB, "open-key")
	third, id3 := dialGateway(t, urlB, "open-key")
	subscribe(t, first, id1, "open-key", "presence-room", sameInfo)
	view := subscribe(t, second, id2, "open-key", "presence-room", sameInfo)
	require.JSONEq(t, `{"presence":{"ids":["same"],"hash":{"same":{"name":"Common"}},"count":1}}`, view.Data)
	subscribe(t, third, id3, "open-key", "presence-room", otherInfo)
	require.Equal(t, "pusher_internal:member_added", readFrame(t, first).Event)
	require.Equal(t, "pusher_internal:member_added", readFrame(t, second).Event)
	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
	require.Equal(t, "pusher_internal:member_removed", readFrame(t, third).Event)

	generation.Store(2)
	cutoff := pusher.Invalidation{AppID: appID, Principal: "user", MinGeneration: 2}
	require.NoError(t, a.Invalidate(cutoff))
	require.NoError(t, right.WriteJSON(frame{Event: pingEvent}))
	require.Equal(t, "pusher:pong", readFrame(t, right).Event)

	stopA()
	after, id := dialGateway(t, urlB, "open-key")
	subscribe(t, after, id, "open-key", "public-room", "")
	require.NoError(t, b.server.Publish(
		t.Context(), "open-app", []string{"public-room"}, pusher.Event{Name: "reconnected", Data: `{}`}, "",
	))
	require.Equal(t, "reconnected", readFrame(t, after).Event)

	stopRedis()
	select {
	case err := <-b.failed:
		require.Error(t, err)
	case <-time.After(8 * time.Second):
		t.Fatal("gateway failed to observe Redis shutdown")
	}
	_, alive := b.lease.Deadline()
	require.False(t, alive)
	require.Error(t, b.Invalidate(cutoff))
}

func testGateway(t *testing.T, cfg pusher.Config, c *redis.Client) (*runtime, string, func()) {
	t.Helper()
	r, err := start(t.Context(), cfg, c, "test-cluster", time.Second)
	require.NoError(t, err)
	http := httptest.NewServer(r.server)
	stop := syncOnce(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		require.NoError(t, r.server.Shutdown(ctx))
		http.Close()
		require.NoError(t, r.close(ctx))
	})
	t.Cleanup(stop)
	return r, "ws" + strings.TrimPrefix(http.URL, "http"), stop
}

func syncOnce(fn func()) func() {
	var once atomic.Bool
	return func() {
		if once.CompareAndSwap(false, true) {
			fn()
		}
	}
}

func dialGateway(t *testing.T, location, key string) (*ws.Conn, string) {
	t.Helper()
	conn, resp, err := ws.DefaultDialer.DialContext(t.Context(), location+"/app/"+key, nil)
	require.NoError(t, err)
	if resp != nil {
		require.NoError(t, resp.Body.Close())
	}
	t.Cleanup(func() { _ = conn.Close() })
	hello := readFrame(t, conn)
	require.Equal(t, "pusher:connection_established", hello.Event)
	var socket struct {
		ID string `json:"socket_id"` //nolint:tagliatelle // Pusher wire name.
	}
	require.NoError(t, json.Unmarshal([]byte(hello.Data), &socket))
	return conn, socket.ID
}

func subscribe(t *testing.T, conn *ws.Conn, id, key, channel, member string) frame {
	t.Helper()
	signing := secret
	if key == "open-key" {
		signing = "open-secret"
	}
	mac := hmac.New(sha256.New, []byte(signing))
	signed := id + ":" + channel
	if member != "" {
		signed += ":" + member
	}
	_, err := mac.Write([]byte(signed))
	require.NoError(t, err)
	data := map[string]string{"channel": channel, "auth": key + ":" + hex.EncodeToString(mac.Sum(nil))}
	if member != "" {
		data["channel_data"] = member
	}
	require.NoError(t, conn.WriteJSON(map[string]any{"event": "pusher:subscribe", "data": data}))
	ack := readFrame(t, conn)
	require.Equal(t, "pusher_internal:subscription_succeeded", ack.Event, ack.Data)
	return ack
}

func readFrame(t *testing.T, conn *ws.Conn) frame {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	var result frame
	require.NoError(t, conn.ReadJSON(&result))
	return result
}

func TestCrossNodePresenceSender(t *testing.T) {
	ca, cb, _ := testredis.Stoppable(t)
	cfg := pusher.Config{AllowMissingOrigin: true, Apps: []pusher.App{{ID: appID, Key: appKey, Secret: secret}}}
	_, urlA, _ := testGateway(t, cfg, ca)
	_, urlB, _ := testGateway(t, cfg, cb)
	sender, alice := dialGateway(t, urlA, appKey)
	peer, bob := dialGateway(t, urlB, appKey)
	const channel = "presence-room"
	subscribe(t, sender, alice, appKey, channel, `{"user_id":"alice","user_info":{}}`)
	subscribe(t, peer, bob, appKey, channel, `{"user_id":"bob","user_info":{}}`)
	require.Equal(t, "pusher_internal:member_added", readFrame(t, sender).Event)
	require.NoError(t, sender.WriteJSON(map[string]string{
		"event": "client-typing", "channel": channel, "data": "typing", "user_id": "forged",
	}))
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(4*time.Second)))
	var event map[string]string
	require.NoError(t, peer.ReadJSON(&event))
	require.Equal(t, "client-typing", event["event"])
	require.Equal(t, "typing", event["data"])
	require.Equal(t, "alice", event["user_id"])
	require.NoError(t, sender.WriteJSON(frame{Event: pingEvent}))
	require.Equal(t, "pusher:pong", readFrame(t, sender).Event)
}

func TestCrossNodePresencePreservesProfileBudget(t *testing.T) {
	ca, cb, _ := testredis.Stoppable(t)
	cfg := pusher.Config{AllowMissingOrigin: true, Apps: []pusher.App{{ID: appID, Key: appKey, Secret: secret}}}
	_, urlA, _ := testGateway(t, cfg, ca)
	_, urlB, _ := testGateway(t, cfg, cb)
	left, leftID := dialGateway(t, urlA, appKey)
	right, rightID := dialGateway(t, urlB, appKey)
	const channel = "presence-room"
	subscribe(t, right, rightID, appKey, channel, `{"user_id":"bob","user_info":{}}`)
	// 1024 native JSON bytes; default Go HTML escaping would make it larger.
	profile := strings.Repeat("<&>", 337) + "<"
	data := `{"user_id":"alice","user_info":{"name": "` + profile + `"}}`
	subscribe(t, left, leftID, appKey, channel, data)
	member := readFrame(t, right)
	require.Equal(t, "pusher_internal:member_added", member.Event)
	require.JSONEq(t, `{"user_id":"alice","user_info":{"name":"`+profile+`"}}`, member.Data)
	third, thirdID := dialGateway(t, urlB, appKey)
	subscribe(t, third, thirdID, appKey, channel, `{"user_id":"carol","user_info":{}}`)
	// Alice's original profile and the next relayed snapshot represent the
	// same membership. The new member must not trigger a false Alice update.
	added := readFrame(t, left)
	require.Equal(t, "pusher_internal:member_added", added.Event)
	require.JSONEq(t, `{"user_id":"carol","user_info":{}}`, added.Data)
}
