//nolint:testpackage // Examine the private two-phase physical writer deadline.
package pusher

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

const writerSession = "login"

func TestClusterLeaseBoundsProtectedPhysicalWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, app := newPolicyTestServer(t, nilAuthorizer)
		c := writerSocket(s, app, "1.2")
		lease := time.Now().Add(time.Second)
		s.writerLease = func() (time.Time, bool) { return lease, time.Now().Before(lease) }
		sub := &subscription{
			socket: c, name: reviewPrivate, generation: 1, deadline: time.Now().Add(time.Minute),
			binding: Binding{Principal: writerSubject, SessionRef: writerSession},
		}
		require.NoError(t, s.join(sub))
		w := &recordingWriter{}
		require.NoError(t, c.writeFrame(w))
		require.Equal(t, lease, w.deadline)
		require.Len(t, w.frames, 1)

		time.Sleep(time.Second)
		require.ErrorIs(t, c.writeFrame(w), errRetrySocket)
		require.Len(t, w.frames, 1)
	})
}
