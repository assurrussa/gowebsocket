//nolint:testpackage // Exercise the reader and recipient queue under a deterministic clock.
package pusher

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClientEventsResetPerSocketAfterOneSecond(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, app := newPolicyTestServer(t, nilAuthorizer)
		first, second := writerSocket(s, app, "1.1"), writerSocket(s, app, "2.2")
		for _, sender := range []*socket{first, second} {
			require.NoError(t, s.join(&subscription{socket: sender, name: reviewPrivate}))
		}
		peer := addPolicyTestSubscription(app, reviewPrivate, "3.3", false).socket
		message := command{Event: "client-typing", Channel: reviewPrivate, Data: []byte(`{"typing":true}`)}
		for range 10 {
			first.clientEvent(t.Context(), message)
		}
		require.Len(t, peer.queue, 10)
		time.Sleep(time.Second - time.Nanosecond)
		first.clientEvent(t.Context(), message)
		require.Len(t, peer.queue, 10)
		second.clientEvent(t.Context(), message)
		require.Len(t, peer.queue, 11)
		time.Sleep(time.Nanosecond)
		first.clientEvent(t.Context(), message)
		require.Len(t, peer.queue, 12)
	})
}
