//nolint:testpackage // Deterministically hold a full writer queue during subscription admission.
package pusher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFullQueueRetriesNewSubscriptionAndPreservesExistingOne(t *testing.T) {
	t.Parallel()

	server := &Server{cfg: Config{
		MaxQueuedMessages: 1, MaxQueuedBytes: 1024, MaxChannelsPerConnection: 3,
	}}
	app := &application{channels: make(map[string]*channel), maintenance: make(chan struct{}, 1)}
	conn := &socket{
		app: app, wake: make(chan struct{}, 1), subs: make(map[string]*subscription),
	}

	const existing = "existing"
	require.NoError(t, server.subscribe(t.Context(), conn, channelCommand{Channel: existing}))
	active := conn.subs[existing]
	require.NotNil(t, active)
	require.Len(t, conn.queue, 1)
	// The writer has not published the queued acknowledgement.
	require.NoError(t, server.subscribe(t.Context(), conn, channelCommand{Channel: existing}))
	require.False(t, active.overflow)
	require.Len(t, conn.queue, 1)

	const newChannel = "new"
	require.ErrorIs(t, server.subscribe(t.Context(), conn, channelCommand{Channel: newChannel}), errRetrySubscription)
	require.NotContains(t, conn.subs, newChannel)
	require.NotContains(t, app.channels, newChannel)
	require.Same(t, active, conn.subs[existing])
	require.False(t, active.overflow)
	require.Len(t, conn.queue, 1)
}
