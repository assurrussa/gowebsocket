//nolint:testpackage // These tests control admission and authorization without network scheduling.
package pusher

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// Unit tests that inspect queue accounting without a transport perform both
// preparation and final commit synchronously.
func (s *Server) takeFrame(c *socket) (frame, bool) {
	_, prepared, _ := s.commitFrame(c, writeWindow{})
	f, _, ok := s.commitFrame(c, prepared)
	if ok && f.sub != nil && f.sub.binding.Principal != "" {
		s.finishWrite(f.sub)
	}
	return f, ok
}

// Inspect the final publication decision in tests that have already dequeued
// their synthetic frame and do not run a transport writer.
func (s *Server) canWrite(f frame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	return !f.stale(now) && !f.awaitingPolicy() && f.sub.canDeliver(now)
}

func TestAddressedInvalidationFencesOnlyMatchingPendingSubscription(t *testing.T) {
	t.Parallel()
	const appID, topic, subject = "tenant", "private-orders", "anna"
	for _, target := range []string{subject, writerObserver} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			begin, release := make(chan struct{}), make(chan struct{})
			appSettings := App{
				ID: appID, Key: reviewKey, Secret: reviewSecret, Protected: true,
				Authorize: func(ctx context.Context, _ []AccessRequest) ([]AccessDecision, error) {
					close(begin)
					select {
					case <-release:
						return []AccessDecision{{Allowed: true, Generation: 1, TTL: time.Minute}}, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			}
			app := &application{
				settings: appSettings, principalFloors: make(map[string]uint64), sessionFloors: make(map[string]uint64),
				principals: make(map[string]map[*subscription]struct{}), sessionRefs: make(map[string]map[*subscription]struct{}),
				channels: make(map[string]*channel), wake: make(chan struct{}, 1),
			}
			server := &Server{
				cfg: Config{
					AuthorizeTimeout: time.Second, RefreshInterval: time.Millisecond,
					MaxChannelsPerConnection: 16, MaxQueuedMessages: 64, MaxQueuedBytes: 1 << 20,
				},
				byID: map[string]*application{appID: app}, authorization: make(chan struct{}, 1),
			}
			conn := &socket{
				id: "100.1", app: app, wake: make(chan struct{}, 1), subs: make(map[string]*subscription),
				bindings: map[string]registration{topic: {
					binding: Binding{AppID: appID, Channel: topic, SocketID: "100.1", Principal: subject, SessionRef: "session"},
					expiry:  time.Now().Add(time.Minute),
				}},
			}
			done := make(chan error, 1)
			go func() {
				done <- server.subscribe(t.Context(), conn, channelCommand{
					Channel: topic, Auth: appSettings.Key + ":" + string(sign(appSettings.Secret, conn.id+":"+topic)),
				})
			}()
			select {
			case <-begin:
			case err := <-done:
				t.Fatalf("subscription did not reach authorization: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("subscription did not reach authorization")
			}
			err := server.Invalidate(Invalidation{AppID: appID, Principal: target, MinGeneration: 2})
			close(release)
			require.NoError(t, err)
			if target == subject {
				require.ErrorIs(t, <-done, ErrUnavailable)
			} else {
				require.NoError(t, <-done)
			}
		})
	}
}

func TestAuthorizationLifetimeIncludesTimeInTransit(t *testing.T) {
	t.Parallel()
	for _, offset := range []time.Duration{-time.Hour, time.Hour} {
		t.Run(offset.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s := &Server{
					cfg:           Config{AuthorizeTimeout: time.Second, RefreshInterval: 10 * time.Millisecond},
					authorization: make(chan struct{}, 1),
				}
				app := &application{settings: App{
					Authorize: func(_ context.Context, _ []AccessRequest) ([]AccessDecision, error) {
						time.Sleep(50 * time.Millisecond)
						remoteNow := time.Now().Add(offset)
						remoteExpiry := remoteNow.Add(150 * time.Millisecond)
						// The authorization service sends a duration. Its wall clock
						// is independent from the gateway's monotonic timer.
						remaining := remoteExpiry.Sub(remoteNow)
						time.Sleep(150 * time.Millisecond)
						return []AccessDecision{{Allowed: true, Generation: 1, TTL: remaining}}, nil
					},
				}}
				sent, decisions, err := s.authorize(t.Context(), app, []AccessRequest{{}})
				require.NoError(t, err)
				require.GreaterOrEqual(t, time.Since(sent), 200*time.Millisecond)
				require.False(t, s.validChannelGrant(decisions[0], 1, sent))
				require.False(t, validGrant(decisions[0], 1, sent))
			})
		})
	}
}
