//nolint:testpackage // Queue pressure and accounting are internal invariants.
package pusher

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/fasthttp/websocket"
	"github.com/stretchr/testify/require"
)

func TestReadyQueueOverflowPromptsReconnect(t *testing.T) {
	t.Parallel()
	s, err := New(Config{
		Apps:               []App{{ID: reviewApp, Key: reviewKey, Secret: reviewSecret}},
		AllowMissingOrigin: true, MaxQueuedMessages: 2,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.NoError(t, s.Shutdown(ctx))
	})
	endpoint := httptest.NewServer(s)
	t.Cleanup(endpoint.Close)
	url := "ws" + strings.TrimPrefix(endpoint.URL, "http") + "/app/" + reviewKey
	client, response, err := ws.DefaultDialer.DialContext(t.Context(), url, nil)
	if response != nil {
		require.NoError(t, response.Body.Close())
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.SetReadDeadline(time.Now().Add(time.Second)))
	_, _, err = client.ReadMessage() // connection_established
	require.NoError(t, err)

	fillQueue := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, c := range s.byID[reviewApp].sockets {
			busy, quiet := &subscription{socket: c, name: "ticker"}, &subscription{socket: c, name: "notice"}
			require.NoError(t, s.join(busy))
			require.NoError(t, s.join(quiet))
			c.dropSubscriptionFrames(busy)
			c.dropSubscriptionFrames(quiet)
			require.True(t, s.enqueue(c, frame{payload: []byte("tick 1"), sub: busy, business: true}))
			require.True(t, s.enqueue(c, frame{payload: []byte("tick 2"), sub: busy, business: true}))
			require.False(t, s.enqueue(c, frame{payload: []byte("notice"), sub: quiet, business: true}))
			require.False(t, quiet.overflow)
			require.Same(t, quiet, c.subs[quiet.name])
		}
	}
	fillQueue()
	_, _, err = client.ReadMessage()
	require.True(t, ws.IsCloseError(err, closeRetryLater), "expected a reconnect with backoff, got %v", err)
}

func TestPausedSubscriptionCannotOverflowUnrelatedChannel(t *testing.T) {
	t.Parallel()

	s := &Server{cfg: Config{MaxQueuedMessages: 2, MaxQueuedBytes: 64}}
	app := &application{maintenance: make(chan struct{}, 1)}
	c := &socket{app: app, wake: make(chan struct{}, 1)}
	paused := &subscription{socket: c, paused: true, deadline: time.Now().Add(time.Minute)}
	active := &subscription{socket: c}

	s.enqueue(c, frame{payload: []byte("old 1"), sub: paused})
	s.enqueue(c, frame{payload: []byte("old 2"), sub: paused})
	s.enqueue(c, frame{payload: []byte("new"), sub: active})

	require.True(t, paused.overflow)
	require.Zero(t, paused.queuedMessages)
	require.Zero(t, paused.queuedBytes)
	require.False(t, active.overflow)
	require.Len(t, c.queue, 1)
	require.Equal(t, 1, app.queue.QueuedFrames)
	require.Equal(t, 3, app.queue.QueuedBytes)
	f, ok := s.takeFrame(c)
	require.True(t, ok)
	require.Equal(t, "new", string(f.payload))
	require.Zero(t, app.queue.QueuedFrames)
	require.Zero(t, app.queue.QueuedBytes)
}

func TestRemoveDropsOnlyItsFramesImmediately(t *testing.T) {
	t.Parallel()

	s := &Server{cfg: Config{MaxQueuedMessages: 4, MaxQueuedBytes: 64}}
	app := &application{channels: make(map[string]*channel)}
	c := &socket{app: app, wake: make(chan struct{}, 1), subs: make(map[string]*subscription)}
	removed := &subscription{name: "private-removed", socket: c, topic: &channel{subscriptions: make(map[*socket]*subscription)}}
	active := &subscription{name: "private-active", socket: c}
	c.subs[removed.name], c.subs[active.name] = removed, active
	removed.topic.subscriptions[c] = removed
	app.channels[removed.name] = removed.topic

	s.enqueue(c, frame{payload: []byte("sensitive 1"), sub: removed})
	s.enqueue(c, frame{payload: []byte("unrelated"), sub: active})
	s.enqueue(c, frame{payload: []byte("sensitive 2"), sub: removed})

	s.remove(removed)

	require.True(t, removed.closed)
	require.Zero(t, removed.queuedMessages)
	require.Zero(t, removed.queuedBytes)
	require.Equal(t, 1, active.queuedMessages)
	require.Same(t, active, c.subs[active.name])
	require.Len(t, c.queue, 1)
	require.Same(t, active, c.queue[0].sub)
	require.Equal(t, 1, app.queue.QueuedFrames)
	require.Equal(t, len("unrelated"), app.queue.QueuedBytes)
	require.Equal(t, len("unrelated"), c.bytes)
}
