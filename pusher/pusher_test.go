package pusher_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5" //nolint:gosec // Pusher signs an MD5 body digest with HMAC-SHA256.
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ws "github.com/fasthttp/websocket"
	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher"
)

const (
	appID                 = "flint"
	appKey                = "testkey"
	appSecret             = "testsecret"
	presenceChannel       = "presence-orders.42"
	privateChannel        = "private-alerts"
	subscriptionSucceeded = "pusher_internal:subscription_succeeded"
	memberAdded           = "pusher_internal:member_added"
	memberRemoved         = "pusher_internal:member_removed"
	annaSubject           = "Anna"
)

type envelope struct {
	Event   string `json:"event"`
	Channel string `json:"channel"`
	Data    string `json:"data"`
}

type browser struct {
	*ws.Conn
	id string
}

func run(t *testing.T, app pusher.App) (*pusher.Server, string) {
	t.Helper()
	s, err := pusher.New(pusher.Config{
		Apps: []pusher.App{app}, AllowMissingOrigin: true, RefreshInterval: 5 * time.Millisecond,
	})
	require.NoError(t, err)
	endpoint := httptest.NewServer(s)
	t.Cleanup(endpoint.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		require.NoError(t, s.Shutdown(ctx))
	})
	return s, endpoint.URL
}

func dial(t *testing.T, addr string) browser {
	t.Helper()
	conn, response, err := ws.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(addr, "http")+"/app/"+appKey, nil)
	if response != nil {
		require.NoError(t, response.Body.Close())
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	handshake := read(t, conn)
	require.Equal(t, "pusher:connection_established", handshake.Event)
	var data map[string]any
	require.NoError(t, json.Unmarshal([]byte(handshake.Data), &data))
	id, ok := data["socket_id"].(string)
	require.True(t, ok)
	require.Regexp(t, `^[0-9]+\.[0-9]+$`, id)
	return browser{Conn: conn, id: id}
}

func read(t *testing.T, conn *ws.Conn) envelope {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	var event envelope
	require.NoError(t, conn.ReadJSON(&event))
	return event
}

func signature(key, input string) string {
	mac := hmac.New(sha256.New, []byte(key))
	_, _ = io.WriteString(mac, input)
	return hex.EncodeToString(mac.Sum(nil))
}

func subscribe(t *testing.T, b browser, channel, channelData string) {
	t.Helper()
	sendSubscribe(t, b, channel, channelData)
	require.Equal(t, subscriptionSucceeded, read(t, b.Conn).Event)
}

func sendSubscribe(t *testing.T, b browser, channel, channelData string) {
	t.Helper()
	input := b.id + ":" + channel
	if channelData != "" {
		input += ":" + channelData
	}
	require.NoError(t, b.WriteJSON(map[string]any{
		"event": "pusher:subscribe", "data": map[string]string{
			"channel": channel, "auth": appKey + ":" + signature(appSecret, input), "channel_data": channelData,
		},
	}))
}

func publishHTTP(t *testing.T, addr, body string, stamp int64, mutate bool) int {
	t.Helper()
	path := "/apps/" + appID + "/events"
	digest := md5.Sum([]byte(body)) //nolint:gosec // Verified against the signed Pusher body digest.
	values := url.Values{
		"auth_key": {appKey}, "auth_timestamp": {strconv.FormatInt(stamp, 10)}, "auth_version": {"1.0"},
		"body_md5": {hex.EncodeToString(digest[:])},
	}
	values.Set("auth_signature", signature(appSecret, "POST\n"+path+"\n"+values.Encode()))
	if mutate {
		body += " "
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, addr+path+"?"+values.Encode(),
		bytes.NewBufferString(body))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer resp.Body.Close()
	return resp.StatusCode
}

func TestPusherPresenceProtocolAndSignedHTTP(t *testing.T) {
	t.Parallel()
	_, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	boris, anna1, anna2 := dial(t, addr), dial(t, addr), dial(t, addr)
	subscribe(t, boris, presenceChannel, `{"user_id":"Boris","user_info":{"role":"operator"}}`)
	subscribe(t, anna1, presenceChannel, `{"user_id":77,"user_info":{"role":"operator"}}`)
	join := read(t, boris.Conn)
	require.Equal(t, memberAdded, join.Event)
	require.Contains(t, join.Data, `"user_id":"77"`)
	subscribe(t, anna2, presenceChannel, `{"user_id":"77","user_info":{"role":"operator"}}`)
	subscribe(t, anna2, presenceChannel, `{"user_id":"77","user_info":{"role":"operator"}}`)
	now := time.Now().Unix()
	body := `{"name":"changed","channels":["presence-orders.42"],"data":"{\"status\":\"paid\"}"}`
	require.Equal(t, http.StatusUnauthorized, publishHTTP(t, addr, body, now-601, false))
	require.Equal(t, http.StatusUnauthorized, publishHTTP(t, addr, body, now, true))
	require.Equal(t, http.StatusOK, publishHTTP(t, addr, body, now, false))
	// No second presence join from a numeric/string identity spelling or
	// duplicate subscribe, and no delivery from an unaccepted publication.
	event := read(t, boris.Conn)
	require.Equal(t, "changed", event.Event)
	require.JSONEq(t, `{"status":"paid"}`, event.Data)

	require.NoError(t, anna1.Close())
	require.NoError(t, anna2.Close())
	left := read(t, boris.Conn)
	require.Equal(t, memberRemoved, left.Event)
	require.JSONEq(t, `{"user_id":"77"}`, left.Data)

	body = `{"name":"changed","channel":"presence-orders.42","data":"{}"}`
	require.Equal(t, http.StatusOK, publishHTTP(t, addr, body, now, false))
	require.Equal(t, "changed", read(t, boris.Conn).Event)
}

func bind(t *testing.T, s *pusher.Server, b browser, channel, user string) {
	t.Helper()
	var presenceID string
	if channel == presenceChannel {
		presenceID = user
	}
	require.NoError(t, s.Register(pusher.Binding{
		AppID: appID, SocketID: b.id, Channel: channel, Principal: user,
		SessionRef: "session-" + user, PresenceUserID: presenceID, Generation: 1,
	}))
	member := ""
	if presenceID != "" {
		member = `{"user_id":"` + user + `"}`
	}
	subscribe(t, b, channel, member)
}

func TestIdlePresenceRevocationPreservesOtherChannels(t *testing.T) {
	t.Parallel()
	var generation atomic.Uint64
	generation.Store(1)
	var calls atomic.Int64
	authorizer := func(_ context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
		calls.Add(1)
		revision := generation.Load()
		responses := make([]pusher.AccessDecision, len(requests))
		for i, req := range requests {
			responses[i] = pusher.AccessDecision{
				Allowed:    revision == 1 || req.Principal != annaSubject || req.Channel != presenceChannel,
				Generation: revision, TTL: time.Minute,
			}
		}
		return responses, nil
	}
	s, addr := run(t, pusher.App{
		ID: appID, Key: appKey, Secret: appSecret, Protected: true, Authorize: authorizer,
	})
	boris, anna1, anna2 := dial(t, addr), dial(t, addr), dial(t, addr)
	bind(t, s, boris, presenceChannel, "Boris")
	bind(t, s, anna1, presenceChannel, annaSubject)
	require.Equal(t, memberAdded, read(t, boris.Conn).Event)
	bind(t, s, anna2, presenceChannel, annaSubject)
	bind(t, s, anna1, privateChannel, annaSubject)
	generation.Store(2)
	require.NoError(t, s.Invalidate(pusher.Invalidation{AppID: appID, Principal: annaSubject, MinGeneration: 2}))

	left := read(t, boris.Conn)
	require.Equal(t, memberRemoved, left.Event)
	require.JSONEq(t, `{"user_id":"Anna"}`, left.Data)
	event := pusher.Event{Name: "after", Data: "{}"}
	checked := calls.Load()
	require.NoError(t, s.Publish(t.Context(), appID, []string{presenceChannel, privateChannel}, event, ""))
	require.Equal(t, "after", read(t, boris.Conn).Event)
	alert := read(t, anna1.Conn)
	require.Equal(t, "after", alert.Event)
	require.Equal(t, privateChannel, alert.Channel)
	require.Equal(t, checked, calls.Load())
}

func TestEventPolicyFencesOldAudience(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var generation atomic.Uint64
	var newChecked atomic.Bool
	generation.Store(1)
	authorizer := func(ctx context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
		revision := generation.Load()
		if requests[0].Event != nil && requests[0].Event.Name == "new" {
			newChecked.Store(true)
		}
		if requests[0].Event != nil && requests[0].Event.Name == "old" {
			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		responses := make([]pusher.AccessDecision, len(requests))
		for i := range requests {
			responses[i] = pusher.AccessDecision{Allowed: true, Generation: revision, TTL: time.Minute, CheckEvent: true}
		}
		return responses, nil
	}
	s, addr := run(t, pusher.App{
		ID: appID, Key: appKey, Secret: appSecret, Protected: true, Authorize: authorizer,
	})
	anna := dial(t, addr)
	bind(t, s, anna, privateChannel, annaSubject)
	published := make(chan error, 1)
	go func() {
		published <- s.Publish(t.Context(), appID, []string{privateChannel}, pusher.Event{Name: "old", Data: "{}"}, "")
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("publish did not check event access")
	}
	generation.Store(2)
	require.NoError(t, s.Invalidate(pusher.Invalidation{AppID: appID, Principal: annaSubject, MinGeneration: 2}))
	close(release)
	require.NoError(t, <-published)
	// Once reauthorized, send another marker even if the first attempt was
	// dropped while paused. A late grant must never release the old payload.
	require.Eventually(t, func() bool {
		err := s.Publish(t.Context(), appID, []string{privateChannel}, pusher.Event{Name: "new", Data: "{}"}, "")
		return err == nil && newChecked.Load()
	}, time.Second, time.Millisecond)
	require.Equal(t, "new", read(t, anna.Conn).Event)
}

func TestMissedInvalidationExpiresIdlePresence(t *testing.T) {
	t.Parallel()
	var authorityOffline atomic.Bool
	authorizer := func(_ context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
		decisions := make([]pusher.AccessDecision, len(requests))
		for i, req := range requests {
			decisions[i] = pusher.AccessDecision{Allowed: true, Generation: 1, TTL: time.Minute}
			if req.Principal == annaSubject {
				decisions[i].TTL = 250 * time.Millisecond
				decisions[i].Unavailable = authorityOffline.Load()
			}
		}
		return decisions, nil
	}
	s, addr := run(t, pusher.App{
		ID: appID, Key: appKey, Secret: appSecret, Protected: true, Authorize: authorizer,
	})
	boris, anna := dial(t, addr), dial(t, addr)
	bind(t, s, boris, presenceChannel, "Boris")
	bind(t, s, anna, presenceChannel, annaSubject)
	require.Equal(t, memberAdded, read(t, boris.Conn).Event)

	// No revocation signal or application event is sent during the outage.
	authorityOffline.Store(true)
	leave := read(t, boris.Conn)
	require.Equal(t, memberRemoved, leave.Event)
	require.JSONEq(t, `{"user_id":"Anna"}`, leave.Data)
}

func TestTransientInitialAuthorizationRequestsProtocolReconnect(t *testing.T) {
	t.Parallel()
	var accept atomic.Bool
	server, addr := run(t, pusher.App{
		ID: appID, Key: appKey, Secret: appSecret, Protected: true,
		Authorize: func(_ context.Context, in []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
			decisions := make([]pusher.AccessDecision, len(in))
			for i := range decisions {
				decisions[i] = pusher.AccessDecision{
					Allowed: accept.Load(), Unavailable: !accept.Load(), Generation: 1, TTL: time.Minute,
				}
			}
			return decisions, nil
		},
	})
	first := dial(t, addr)
	require.NoError(t, server.Register(pusher.Binding{
		AppID: appID, SocketID: first.id, Channel: privateChannel, Principal: annaSubject,
		SessionRef: "session", Generation: 1,
	}))
	sendSubscribe(t, first, privateChannel, "")
	_, _, err := first.ReadMessage()
	require.True(t, ws.IsCloseError(err, 4100), "expected Pusher reconnect with backoff, got %v", err)

	accept.Store(true)
	second := dial(t, addr)
	require.NotEqual(t, first.id, second.id)
	require.NoError(t, server.Register(pusher.Binding{
		AppID: appID, SocketID: second.id, Channel: privateChannel, Principal: annaSubject,
		SessionRef: "session", Generation: 1,
	}))
	subscribe(t, second, privateChannel, "")
	require.NoError(t, second.WriteJSON(map[string]any{"event": "pusher:ping", "data": map[string]any{}}))
	require.Equal(t, "pusher:pong", read(t, second.Conn).Event)
}

func TestOversizedPresenceInfoLeavesExistingChannelUsable(t *testing.T) {
	t.Parallel()
	server, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	tab := dial(t, addr)
	subscribe(t, tab, "public-alerts", "")
	sendSubscribe(t, tab, presenceChannel, `{"user_id":"Anna","user_info":{"label":"`+strings.Repeat("x", 1024)+`"}}`)
	refusal := read(t, tab.Conn)
	require.Equal(t, "pusher:subscription_error", refusal.Event)
	require.Equal(t, presenceChannel, refusal.Channel)
	require.NoError(t, server.Publish(t.Context(), appID, []string{"public-alerts"},
		pusher.Event{Name: "message", Data: "{}"}, ""))
	require.Equal(t, "message", read(t, tab.Conn).Event)
}
