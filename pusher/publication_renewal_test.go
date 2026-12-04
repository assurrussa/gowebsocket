//nolint:testpackage // Interleave event decisions and channel renewals without network scheduling.
package pusher

import (
	"context"
	"net/http"
	"strconv"
	"sync"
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

const (
	overlappingFirst  = "overlapping-first"
	overlappingSecond = "overlapping-second"
	firstBatchChannel = "private-first-batch"
)

type overlappingPublicationCase struct {
	name             string
	channelFirst     bool
	waitingForBatch  bool
	duringRenewal    bool
	denySecond       bool
	fullQueue        bool
	revoke           bool
	newerChannel     bool
	firstGeneration  uint64
	renewalError     bool
	want             []string
	wantRenewalFloor []uint64
}

func TestOverlappingHTTPPublicationsAcrossEventGenerationChange(t *testing.T) {
	t.Parallel()
	ordered := []string{overlappingFirst, overlappingSecond}
	for _, tc := range []overlappingPublicationCase{
		{name: "first decision during renewal", want: ordered, wantRenewalFloor: []uint64{2}},
		{name: "first decision after renewal", channelFirst: true, want: ordered, wantRenewalFloor: []uint64{2}},
		{name: "first check starts during renewal", waitingForBatch: true, want: ordered, wantRenewalFloor: []uint64{2}},
		{name: "new publication during renewal", duringRenewal: true, want: ordered, wantRenewalFloor: []uint64{2}},
		{
			name: "second publication denied during renewal", duringRenewal: true, denySecond: true,
			want: []string{overlappingFirst}, wantRenewalFloor: []uint64{2},
		},
		{
			name: "invalidation after new publication during renewal", duringRenewal: true, revoke: true,
			wantRenewalFloor: []uint64{2, 2},
		},
		{
			name: "full queue during renewal", duringRenewal: true, fullQueue: true,
			want: []string{overlappingFirst}, wantRenewalFloor: []uint64{2},
		},
		{name: "explicit session invalidation", revoke: true, channelFirst: true, wantRenewalFloor: []uint64{2, 2}},
		{name: "grant skips event generation", newerChannel: true, channelFirst: true, wantRenewalFloor: []uint64{2}},
		{
			name: "first decision supersedes renewal", firstGeneration: 3,
			want: []string{overlappingFirst}, wantRenewalFloor: []uint64{2, 3},
		},
		{name: "failed renewal fences awaiting decisions", renewalError: true, channelFirst: true, wantRenewalFloor: []uint64{2, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { checkOverlappingHTTPPublications(t, tc) })
		})
	}
}

type overlappingAuthority struct {
	scenario           overlappingPublicationCase
	releaseFirst       chan struct{}
	releaseChannel     chan struct{}
	renewalFloors      []uint64
	deniedSecondChecks int
}

func (a *overlappingAuthority) authorize(ctx context.Context, requests []AccessRequest) ([]AccessDecision, error) {
	req := requests[0]
	generation := uint64(2)
	allowed := true
	switch {
	case req.Event == nil:
		a.renewalFloors = append(a.renewalFloors, req.MinGeneration)
		select {
		case <-a.releaseChannel:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if a.scenario.renewalError && len(a.renewalFloors) == 1 {
			return nil, ErrUnavailable
		}
		generation = req.MinGeneration
		if a.scenario.newerChannel {
			generation = 3
		}
	case req.Event.Name == overlappingFirst:
		if !a.scenario.waitingForBatch || req.Channel == firstBatchChannel {
			select {
			case <-a.releaseFirst:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if req.Channel == firstBatchChannel {
			generation = 1
		} else {
			generation = max(generation, a.scenario.firstGeneration)
		}
	case req.Event.Name == overlappingSecond && a.scenario.denySecond:
		a.deniedSecondChecks++
		allowed = false
	}
	decisions := make([]AccessDecision, len(requests))
	for i := range decisions {
		decisions[i] = AccessDecision{Allowed: allowed, Generation: generation, TTL: time.Minute, CheckEvent: true}
	}
	return decisions, nil
}

func checkOverlappingHTTPPublications(t *testing.T, tc overlappingPublicationCase) {
	t.Helper()
	authority := overlappingAuthority{
		scenario: tc, releaseFirst: make(chan struct{}), releaseChannel: make(chan struct{}),
	}
	s := newHTTPPolicyTestServer(t, authority.authorize)
	app := s.byID[reviewApp]
	s.mu.Lock()
	sub := addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
	if tc.fullQueue {
		s.cfg.MaxQueuedMessages = 1
	}
	if tc.waitingForBatch {
		for i := range batchSize {
			addPolicyTestSubscription(app, firstBatchChannel, strconv.Itoa(i)+".2", true)
		}
	}
	s.mu.Unlock()
	if tc.waitingForBatch {
		body := []byte(`{"name":"` + overlappingFirst + `","data":"{}","channels":["` +
			firstBatchChannel + `","` + reviewPrivate + `"]}`)
		require.Equal(t, http.StatusOK, postReviewPublication(t, s, body))
	} else {
		publishReviewHTTP(t, s, overlappingFirst)
	}
	releaseFirst := sync.OnceFunc(func() { close(authority.releaseFirst) })
	if tc.duringRenewal {
		releaseFirst()
		synctest.Wait()
		require.Equal(t, []uint64{2}, authority.renewalFloors, "the channel check must start before publication two")
		require.True(t, sub.eventRenewing)
	}
	synctest.Wait()
	publishReviewHTTP(t, s, overlappingSecond)
	synctest.Wait()
	require.Equal(t, []uint64{2}, authority.renewalFloors)
	if tc.denySecond {
		require.Equal(t, 1, authority.deniedSecondChecks, "the second event must be checked while the channel check is pending")
	}
	wantQueued := 2
	if tc.fullQueue || tc.denySecond {
		wantQueued = 1
	}
	require.Len(t, sub.socket.queue, wantQueued)
	require.False(t, sub.overflow)
	require.False(t, sub.socket.retry)
	_, ok := s.takeFrame(sub.socket)
	require.False(t, ok, "no event can pass the pending channel check")

	if tc.revoke {
		require.NoError(t, s.Invalidate(Invalidation{AppID: reviewApp, SessionRef: sub.binding.SessionRef}))
		synctest.Wait()
	}
	if tc.channelFirst {
		close(authority.releaseChannel)
		synctest.Wait()
		if tc.renewalError {
			time.Sleep(250 * time.Millisecond)
			synctest.Wait()
		}
		_, ok := s.takeFrame(sub.socket)
		require.False(t, ok, "the second event cannot bypass the unresolved first")
		releaseFirst()
	} else {
		releaseFirst()
		synctest.Wait()
		close(authority.releaseChannel)
	}
	synctest.Wait()

	require.Equal(t, tc.wantRenewalFloor, authority.renewalFloors)
	for _, name := range tc.want {
		f, ok := s.takeFrame(sub.socket)
		require.True(t, ok, "missing %s", name)
		require.Equal(t, encode(name, reviewPrivate, "{}"), f.payload)
	}
	_, ok = s.takeFrame(sub.socket)
	require.False(t, ok)
	require.Empty(t, sub.socket.queue)
	require.Zero(t, s.policyPublications)
}
