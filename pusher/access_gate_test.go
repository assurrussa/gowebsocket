//nolint:testpackage // This exercises the race between writer dequeue and its final authorization gate.
package pusher

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDequeuedFrameCannotCrossInvalidation(t *testing.T) {
	t.Parallel()
	const (
		appID   = "tenant"
		subject = "anna"
	)
	app := &application{
		settings:        App{Protected: true},
		principalFloors: make(map[string]uint64), sessionFloors: make(map[string]uint64),
		wake: make(chan struct{}, 1),
	}
	server := &Server{
		cfg:  Config{MaxQueuedMessages: 64, MaxQueuedBytes: 1 << 20},
		byID: map[string]*application{appID: app},
	}
	conn := &socket{app: app, wake: make(chan struct{}, 1)}
	previous := time.Now()
	delivery := &subscription{
		socket: conn, binding: Binding{AppID: appID, Principal: subject},
		generation: 7, version: 1, deadline: previous.Add(time.Minute),
	}
	app.principals = map[string]map[*subscription]struct{}{subject: {delivery: {}}}
	server.enqueue(conn, frame{payload: []byte("sensitive"), sub: delivery, disclose: true})
	dequeued, _, ok := server.takeFrame(conn)
	require.True(t, ok)
	require.True(t, server.canWrite(dequeued))

	require.NoError(t, server.Invalidate(Invalidation{AppID: appID, Principal: subject, MinGeneration: 8}))
	require.False(t, server.canWrite(dequeued))

	// A late decision produced before the invalidation cannot release a
	// withheld frame. Only the current generation can clear the pause.
	answer := AccessDecision{Allowed: true, TTL: time.Minute, Generation: 7}
	server.finishRenewal([]renewal{{sub: delivery, version: 1}}, previous, []AccessDecision{answer}, nil)
	require.False(t, server.canWrite(dequeued))
	server.finishRenewal([]renewal{{sub: delivery, version: delivery.version}}, previous, []AccessDecision{answer}, nil)
	require.False(t, server.canWrite(dequeued))
	answer.Generation = 8
	server.finishRenewal([]renewal{{sub: delivery, version: delivery.version}}, previous, []AccessDecision{answer}, nil)
	require.True(t, server.canWrite(dequeued))

	// Duplicate notifications from two Flint pods do not invalidate the
	// freshly applied decision for that same generation.
	require.NoError(t, server.Invalidate(Invalidation{AppID: appID, Principal: subject, MinGeneration: 8}))
	require.True(t, server.canWrite(dequeued))
}

func TestAddressedInvalidationFencesOnlyMatchingPendingSubscription(t *testing.T) {
	t.Parallel()
	const appID, topic, subject = "tenant", "private-orders", "anna"
	for _, target := range []string{subject, "boris"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			begin, release := make(chan struct{}), make(chan struct{})
			appSettings := App{
				ID: appID, Key: "test-key", Secret: "test-secret", Protected: true,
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
