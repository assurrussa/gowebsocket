//nolint:testpackage // Set up subscriptions without network scheduling.
package pusher

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

func TestPublishJoinsPolicyWorkOnShutdown(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		canceled := make(chan struct{})
		release := make(chan struct{})
		published := make(chan error, 1)
		shutdown := make(chan error, 1)
		s := newHTTPPolicyTestServer(t, func(ctx context.Context, _ []AccessRequest) ([]AccessDecision, error) {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-release
			return nil, ctx.Err()
		})
		s.mu.Lock()
		sub := addPolicyTestSubscription(s.byID[reviewApp], reviewPrivate, "1.1", true)
		s.mu.Unlock()
		go func() {
			published <- s.Publish(t.Context(), reviewApp, []string{reviewPrivate}, Event{Name: reviewEvent, Data: "{}"}, "")
		}()
		<-started

		go func() { shutdown <- s.Shutdown(t.Context()) }()
		synctest.Wait()
		var canceledByShutdown bool
		select {
		case <-canceled:
			canceledByShutdown = true
		default:
		}
		returnedDuringCleanup := len(shutdown) != 0
		close(release)
		require.NoError(t, <-shutdown)
		require.NoError(t, <-published)
		require.True(t, canceledByShutdown, "shutdown did not cancel the active authorizer")
		require.False(t, returnedDuringCleanup, "shutdown returned while the authorizer was still cleaning up")
		require.Zero(t, s.policyPublications)
		require.Empty(t, sub.socket.queue)
	})
}

func TestPublishCancelsPolicyWorkWithCaller(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		finished := make(chan error, 1)
		s := newHTTPPolicyTestServer(t, func(ctx context.Context, _ []AccessRequest) ([]AccessDecision, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		s.mu.Lock()
		sub := addPolicyTestSubscription(s.byID[reviewApp], reviewPrivate, "1.1", true)
		s.mu.Unlock()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			finished <- s.Publish(ctx, reviewApp, []string{reviewPrivate}, Event{Name: reviewEvent, Data: "{}"}, "")
		}()
		<-started

		cancel()
		synctest.Wait()
		require.Len(t, finished, 1, "the canceled caller must return before the authorization timeout")
		require.NoError(t, <-finished)
		require.Zero(t, s.policyPublications)
		require.Empty(t, sub.socket.queue)
	})
}
