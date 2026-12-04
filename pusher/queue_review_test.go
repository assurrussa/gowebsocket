//nolint:testpackage // Queue pressure and accounting are internal invariants.
package pusher

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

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
	f, _, ok := s.takeFrame(c)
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
