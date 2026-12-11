package pusher_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher"
)

const clientEventMarker = "marker"

func fenceClientEvent(t *testing.T, b browser) {
	t.Helper()
	// A pong on this socket fences processing of the earlier client frame.
	require.NoError(t, b.WriteJSON(envelope{Event: "pusher:ping"}))
	require.Equal(t, "pusher:pong", read(t, b.Conn).Event)
}

func whisper(t *testing.T, b browser, channel string) {
	t.Helper()
	require.NoError(t, b.WriteJSON(envelope{Event: "client-typing", Channel: channel, Data: `{"typing":true}`}))
	fenceClientEvent(t, b)
}

func TestPrivateClientEvents(t *testing.T) {
	t.Parallel()
	s, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	sender, peer, outsider := dial(t, addr), dial(t, addr), dial(t, addr)
	subscribe(t, sender, privateChannel, "")
	subscribe(t, peer, privateChannel, "")
	whisper(t, sender, privateChannel)
	require.Equal(t, envelope{Event: "client-typing", Channel: privateChannel, Data: `{"typing":true}`}, read(t, peer.Conn))

	whisper(t, outsider, privateChannel)
	require.NoError(t, sender.WriteJSON(json.RawMessage(`{"event":"pusher:unsubscribe","data":{"channel":"private-alerts"}}`)))
	whisper(t, sender, privateChannel)
	require.NoError(t, s.Publish(t.Context(), appID, []string{privateChannel},
		pusher.Event{Name: clientEventMarker, Data: "{}"}, ""))
	require.Equal(t, clientEventMarker, read(t, peer.Conn).Event)
}

func TestClientEventsRefusePublicChannel(t *testing.T) {
	t.Parallel()
	const channel = "alerts"
	s, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	sender, peer := dial(t, addr), dial(t, addr)
	subscribe(t, sender, channel, "")
	subscribe(t, peer, channel, "")
	whisper(t, sender, channel)
	require.NoError(t, s.Publish(t.Context(), appID, []string{channel},
		pusher.Event{Name: clientEventMarker, Data: "{}"}, ""))
	require.Equal(t, clientEventMarker, read(t, peer.Conn).Event)
}

func TestClientEventsRespectRevokedMembership(t *testing.T) {
	t.Parallel()
	var revoked atomic.Bool
	s, addr := run(t, pusher.App{
		ID: appID, Key: appKey, Secret: appSecret, Protected: true,
		Authorize: func(_ context.Context, reqs []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
			responses := make([]pusher.AccessDecision, len(reqs))
			for i, req := range reqs {
				isRevoked := revoked.Load()
				generation := uint64(1)
				if isRevoked {
					generation = 2
				}
				responses[i] = pusher.AccessDecision{
					Allowed:    !isRevoked || req.Principal != annaSubject,
					Generation: generation, TTL: time.Minute,
				}
			}
			return responses, nil
		},
	})
	sender, peer := dial(t, addr), dial(t, addr)
	bind(t, s, sender, privateChannel, annaSubject)
	bind(t, s, peer, privateChannel, "Boris")
	whisper(t, sender, privateChannel)
	require.Equal(t, "client-typing", read(t, peer.Conn).Event)
	revoked.Store(true)
	require.NoError(t, s.Invalidate(pusher.Invalidation{AppID: appID, Principal: annaSubject, MinGeneration: 2}))
	whisper(t, sender, privateChannel)
	require.NoError(t, s.Publish(t.Context(), appID, []string{privateChannel},
		pusher.Event{Name: clientEventMarker, Data: "{}"}, ""))
	require.Equal(t, clientEventMarker, read(t, peer.Conn).Event)
}

func TestClientEventsDoNotBlockSocketReader(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	authorize := func(_ context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
		if requests[0].Event != nil {
			entered <- struct{}{}
			select {
			case <-release:
			case <-t.Context().Done():
				return nil, t.Context().Err()
			}
		}
		result := make([]pusher.AccessDecision, len(requests))
		for i := range result {
			result[i] = pusher.AccessDecision{Allowed: true, Generation: 1, TTL: time.Minute, CheckEvent: true}
		}
		return result, nil
	}
	s, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret, Protected: true, Authorize: authorize})
	sender, peer := dial(t, addr), dial(t, addr)
	bind(t, s, sender, privateChannel, annaSubject)
	bind(t, s, peer, privateChannel, "Boris")
	whisper(t, sender, privateChannel)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("recipient event check was not started")
	}
	unblock.Do(func() { close(release) })
	require.Equal(t, "client-typing", read(t, peer.Conn).Event)
}

func TestClientEventsPreserveStringsAndPresenceSender(t *testing.T) {
	t.Parallel()
	s, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	sender, peer := dial(t, addr), dial(t, addr)
	for _, channel := range []string{privateChannel, presenceChannel} {
		left, right, expectedSender := "", "", ""
		if channel == presenceChannel {
			left = `{"user_id":"alice","user_info":{}}`
			right = `{"user_id":"bob","user_info":{}}`
			expectedSender = "alice"
		}
		subscribe(t, sender, channel, left)
		subscribe(t, peer, channel, right)
		if channel == presenceChannel {
			require.Equal(t, memberAdded, read(t, sender.Conn).Event)
		}
		for _, data := range []json.RawMessage{json.RawMessage(`"typing"`), json.RawMessage(`{"typing":true}`)} {
			require.NoError(t, sender.WriteJSON(struct {
				Event   string          `json:"event"`
				Channel string          `json:"channel"`
				Data    json.RawMessage `json:"data"`
				UserID  string          `json:"user_id"` //nolint:tagliatelle // Pusher wire name.
			}{Event: "client-status", Channel: channel, Data: data, UserID: "not-alice"}))
			fenceClientEvent(t, sender)
			require.NoError(t, s.Publish(t.Context(), appID, []string{channel},
				pusher.Event{Name: clientEventMarker, Data: "{}"}, ""))
			var message struct {
				envelope
				UserID *string `json:"user_id"` //nolint:tagliatelle // Pusher wire name.
			}
			require.NoError(t, peer.ReadJSON(&message))
			require.Equal(t, "client-status", message.Event)
			require.Equal(t, channel, message.Channel)
			require.Equal(t, strings.Trim(string(data), `"`), message.Data)
			if expectedSender == "" {
				require.Nil(t, message.UserID)
			} else {
				require.NotNil(t, message.UserID)
				require.Equal(t, expectedSender, *message.UserID)
			}
			require.Equal(t, clientEventMarker, read(t, peer.Conn).Event)
			require.Equal(t, clientEventMarker, read(t, sender.Conn).Event)
		}
	}
}
