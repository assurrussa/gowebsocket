//nolint:testpackage // Interleave event decisions and channel renewals without network scheduling.
package pusher

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEventDecisionWaitsForConcurrentChannelRenewal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		channelAllowed bool
		checkEvent     bool
		expireEvent    bool
		invalidation   *Invalidation
		wantDelivery   bool
	}{
		{name: "matching grant", channelAllowed: true, checkEvent: true, wantDelivery: true},
		{name: "event checks disabled by fresh channel grant", channelAllowed: true, wantDelivery: true},
		{name: "denied channel", checkEvent: true},
		{name: "expired event", channelAllowed: true, checkEvent: true, expireEvent: true},
		{
			name: "newer generation", channelAllowed: true, checkEvent: true,
			invalidation: &Invalidation{AppID: reviewApp, MinGeneration: 3},
		},
		{
			name: "same-generation session invalidation", channelAllowed: true, checkEvent: true,
			invalidation: &Invalidation{AppID: reviewApp, SessionRef: "1.1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				const eventTTL = time.Second
				s, app := newPolicyTestServer(t, func(_ context.Context, req []AccessRequest) ([]AccessDecision, error) {
					require.NotNil(t, req[0].Event, "an existing renewal already owns the channel check")
					return []AccessDecision{{Allowed: true, Generation: 2, TTL: eventTTL, CheckEvent: true}}, nil
				})
				sub := addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
				sub.refreshing = true
				old := renewal{sub: sub, version: sub.version, request: sub.request(nil)}

				const pendingEvent, nextEvent = "pending-renewal", "after-renewal"
				event := Event{Name: pendingEvent, Data: "{}"}
				require.NoError(t, s.Publish(t.Context(), reviewApp, []string{reviewPrivate}, event, ""))
				require.Len(t, sub.socket.queue, 1)
				require.False(t, s.canWrite(sub.socket.queue[0]), "the channel has not granted generation 2")
				require.True(t, sub.paused)

				s.finishRenewal([]renewal{old}, time.Now(), []AccessDecision{{
					Allowed: true, Generation: 1, TTL: time.Minute, CheckEvent: true,
				}}, nil)
				require.True(t, sub.paused, "the old in-flight grant must be fenced")
				require.False(t, sub.refreshing)

				generation := uint64(2)
				if tc.invalidation != nil {
					require.NoError(t, s.Invalidate(*tc.invalidation))
					generation = max(generation, tc.invalidation.MinGeneration)
				}
				if tc.expireEvent {
					time.Sleep(eventTTL)
				}
				sub.refreshing = true
				fresh := renewal{sub: sub, version: sub.version, request: sub.request(nil)}
				require.Equal(t, generation, fresh.request.MinGeneration)
				s.finishRenewal([]renewal{fresh}, time.Now(), []AccessDecision{{
					Allowed: tc.channelAllowed, Generation: generation, TTL: time.Minute, CheckEvent: tc.checkEvent,
				}}, nil)
				if tc.wantDelivery {
					event.Name = nextEvent
					require.NoError(t, s.Publish(t.Context(), reviewApp, []string{reviewPrivate}, event, ""))
					for _, name := range []string{pendingEvent, nextEvent} {
						got, ok := s.takeFrame(sub.socket)
						require.True(t, ok)
						require.True(t, s.canWrite(got))
						require.Contains(t, string(got.payload), name)
					}
				} else {
					_, ok := s.takeFrame(sub.socket)
					require.False(t, ok)
				}
				require.Empty(t, sub.socket.queue)
			})
		})
	}
}

func TestChannelRenewalCompletesBeforeEventDecision(t *testing.T) {
	t.Parallel()
	const eventTTL = time.Second
	for _, tc := range []struct {
		name          string
		channelGen    uint64
		eventGen      uint64
		checkEvent    bool
		eventDelay    time.Duration
		revokeSession bool
		wantDelivery  bool
	}{
		{name: "matching grant", channelGen: 2, eventGen: 2, checkEvent: true, wantDelivery: true},
		{name: "new generation disables event checks", channelGen: 2, eventGen: 2, wantDelivery: true},
		{name: "same generation disables event checks", channelGen: 1, eventGen: 1, wantDelivery: true},
		{name: "obsolete generation", channelGen: 2, eventGen: 1, checkEvent: true},
		{name: "expired event", channelGen: 2, eventGen: 2, checkEvent: true, eventDelay: eventTTL},
		{name: "same-generation session invalidation", channelGen: 2, eventGen: 2, checkEvent: true, revokeSession: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				const first, second = "before-channel-grant", "after-channel-grant"
				release := make(chan struct{})
				s, app := newPolicyTestServer(t, func(ctx context.Context, req []AccessRequest) ([]AccessDecision, error) {
					event := req[0].Event
					if event == nil {
						return nil, ErrInvalid
					}
					decision := AccessDecision{Allowed: true, Generation: 2, TTL: time.Minute}
					if event.Name == first {
						select {
						case <-release:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
						decision.Generation = tc.eventGen
						decision.TTL = eventTTL
					}
					return []AccessDecision{decision}, nil
				})
				sub := addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
				channels := []string{reviewPrivate}
				published := make(chan error, 1)
				go func() {
					published <- s.Publish(t.Context(), reviewApp, channels, Event{Name: first, Data: "{}"}, "")
				}()
				synctest.Wait()
				require.Len(t, sub.socket.queue, 1)
				finishGrant := func() {
					sub.refreshing = true
					refresh := renewal{sub: sub, version: sub.version, request: sub.request(nil)}
					s.finishRenewal([]renewal{refresh}, time.Now(), []AccessDecision{{
						Allowed: true, Generation: tc.channelGen, TTL: time.Minute, CheckEvent: tc.checkEvent,
					}}, nil)
				}
				finishGrant()
				if tc.revokeSession {
					require.NoError(t, s.Invalidate(Invalidation{AppID: reviewApp, SessionRef: sub.binding.SessionRef}))
					finishGrant()
				}
				require.NoError(t, s.Publish(t.Context(), reviewApp, channels, Event{Name: second, Data: "{}"}, ""))
				if !tc.revokeSession {
					_, ok := s.takeFrame(sub.socket)
					require.False(t, ok, "the approved second event must wait for the first check")
				}
				time.Sleep(tc.eventDelay)
				close(release)
				require.NoError(t, <-published)
				if tc.wantDelivery {
					f, ok := s.takeFrame(sub.socket)
					require.True(t, ok)
					require.Equal(t, encode(first, reviewPrivate, "{}"), f.payload)
				}
				f, ok := s.takeFrame(sub.socket)
				require.True(t, ok)
				require.Equal(t, encode(second, reviewPrivate, "{}"), f.payload)
				require.Empty(t, sub.socket.queue)
			})
		})
	}
}
