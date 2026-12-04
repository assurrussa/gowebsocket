//nolint:testpackage // These tests control binding and socket state without network scheduling.
package pusher

import (
	"context"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBindingSurvivesFullBurstOfSubscriptions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := newHTTPPolicyTestServer(t, func(_ context.Context, requests []AccessRequest) ([]AccessDecision, error) {
			time.Sleep(1900 * time.Millisecond)
			return []AccessDecision{{Allowed: true, TTL: 2 * time.Minute, Generation: requests[0].MinGeneration}}, nil
		})
		app := s.byID[reviewApp]
		c := writerSocket(s, app, "1.1")
		c.stop = func() {}
		s.mu.Lock()
		app.sockets[c.id] = c
		s.mu.Unlock()

		const total = 32
		require.Equal(t, total, s.cfg.MaxChannelsPerConnection)
		commands := make([]channelCommand, 0, total)
		for i := range total {
			channel := "private-burst-" + strconv.Itoa(i)
			commands = append(commands, registerRecoveryBinding(t, s, c, channel))
		}
		for _, command := range commands {
			require.NoError(t, s.subscribe(t.Context(), c, command), "%s", command.Channel)
		}
		require.Len(t, c.subs, total)
		require.Empty(t, c.bindings)
	})
}

func TestConfigRejectsBindingLifetimeOverflow(t *testing.T) {
	t.Parallel()
	_, err := New(Config{
		AuthorizeTimeout: time.Duration(math.MaxInt64),
		Apps:             []App{{ID: reviewApp, Key: reviewKey, Secret: reviewSecret}},
	})
	require.ErrorIs(t, err, ErrInvalid)
}

func TestOversizedPresenceRosterCanRecover(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	s.cfg.MaxQueuedBytes = 1000
	const room = "presence-sized-roster"
	member := func(id string, labelBytes int) *subscription {
		return &subscription{
			socket: writerSocket(s, app, id), name: room, userID: id,
			info: map[string]any{"label": strings.Repeat("x", labelBytes)},
		}
	}
	next := member("incoming", 520)
	first := member("existing", 520)
	require.NoError(t, s.join(first))
	require.ErrorIs(t, s.join(next), errRetrySubscription)
	require.ErrorIs(t, s.join(member("oversized", 1000)), ErrInvalid)
	s.remove(first)
	require.NoError(t, s.join(next))
}

func TestTemporarySubscriptionFailureFencesSocketBeforeRetryClose(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, func(context.Context, []AccessRequest) ([]AccessDecision, error) {
		return nil, ErrUnavailable
	})
	s.cfg.MaxChannelsPerConnection = 32
	c := writerSocket(s, app, "1.1")
	app.sockets[c.id] = c
	active := &subscription{socket: c, name: reviewPublic}
	require.NoError(t, s.join(active))

	cmd := registerRecoveryBinding(t, s, c, reviewPrivate)
	data, err := json.Marshal(cmd)
	require.NoError(t, err)
	require.False(t, c.handle(t.Context(), command{Event: "pusher:subscribe", Data: data}))
	require.False(t, publicationEligible(active, "", time.Now()))
	_, window, committed := s.commitFrame(c, writeWindow{})
	require.False(t, committed)
	require.True(t, window.retry)
}

func registerRecoveryBinding(t *testing.T, s *Server, c *socket, channel string) channelCommand {
	t.Helper()
	require.NoError(t, s.Register(Binding{
		AppID: reviewApp, Channel: channel, SocketID: c.id, Generation: 1,
		Principal: "recovery-subject", SessionRef: "subscription-recovery-session",
	}))
	return channelCommand{Channel: channel, Auth: reviewKey + ":" + string(sign(reviewSecret, c.id+":"+channel))}
}
