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
