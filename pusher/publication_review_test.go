//nolint:testpackage // These tests inspect queue admission and synthetic renewal without network scheduling.
package pusher

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	reviewApp     = "tenant"
	reviewKey     = "test-key"
	reviewSecret  = "test-secret"
	reviewPrivate = "private-changes"
	reviewPublic  = "changes"
	reviewEvent   = "change"
)

func newPolicyTestServer(
	t *testing.T, authorizer func(context.Context, []AccessRequest) ([]AccessDecision, error),
) (*Server, *application) {
	t.Helper()
	s := &Server{
		cfg: Config{
			AuthorizeTimeout:  5 * time.Second,
			RefreshInterval:   time.Millisecond,
			MaxQueuedMessages: 64,
			MaxQueuedBytes:    1 << 20,
			MaxEventBytes:     64 << 10,
		},
		byID:               make(map[string]*application),
		byKey:              make(map[string]*application),
		authorization:      make(chan struct{}, 32),
		publicationContext: context.Background(),
	}
	require.NoError(t, s.addApp(App{
		ID: reviewApp, Key: reviewKey, Secret: reviewSecret, Protected: true, Authorize: authorizer,
	}))
	return s, s.byID[reviewApp]
}

func addPolicyTestSubscription(app *application, name, id string, checkEvent bool) *subscription {
	topic := app.channels[name]
	if topic == nil {
		topic = &channel{subscriptions: make(map[*socket]*subscription)}
		app.channels[name] = topic
	}
	conn := &socket{app: app, id: id, wake: make(chan struct{}, 1)}
	sub := &subscription{socket: conn, topic: topic, name: name, checkEvent: checkEvent}
	if checkEvent {
		sub.binding = Binding{AppID: reviewApp, Principal: id, SocketID: id, Channel: name, SessionRef: id}
		sub.generation, sub.minGeneration, sub.version = 1, 1, 1
		sub.deadline = time.Now().Add(time.Minute)
		sub.refreshAt = sub.deadline
		app.index(sub, true)
	}
	topic.subscriptions[conn] = sub
	return sub
}

func TestPolicyAudienceLimitBeforeAnyEnqueue(t *testing.T) {
	t.Parallel()
	calls := 0
	s, app := newPolicyTestServer(t, func(_ context.Context, _ []AccessRequest) ([]AccessDecision, error) {
		calls++
		return nil, ErrUnavailable
	})
	public := addPolicyTestSubscription(app, reviewPublic, "1.1", false)
	for i := range maxPolicyPublicationRecipients {
		addPolicyTestSubscription(app, reviewPrivate, strconv.Itoa(i)+".2", true)
	}
	renewing := addPolicyTestSubscription(app, reviewPrivate, "1.3", true)
	renewing.paused = true
	renewing.eventRenewing = true
	require.ErrorIs(t, s.Publish(t.Context(), reviewApp, []string{reviewPublic, reviewPrivate},
		Event{Name: reviewEvent, Data: "{}"}, ""), ErrUnavailable)
	require.Empty(t, public.socket.queue)
	require.Empty(t, renewing.socket.queue)
	require.Zero(t, s.policyPublications)
	require.Zero(t, calls)
}

func TestPolicyPublicationConcurrencyDoesNotBlockOrdinaryFanout(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{}, maxConcurrentPolicyPublications)
	release := make(chan struct{})
	done := make(chan error, maxConcurrentPolicyPublications)
	s, app := newPolicyTestServer(t, func(ctx context.Context, requests []AccessRequest) ([]AccessDecision, error) {
		entered <- struct{}{}
		select {
		case <-release:
			return []AccessDecision{{Allowed: true, Generation: requests[0].MinGeneration, TTL: time.Minute}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
	public := addPolicyTestSubscription(app, reviewPublic, "2.1", false)
	defer func() {
		close(release)
		for range maxConcurrentPolicyPublications {
			if err := <-done; err != nil {
				t.Errorf("admitted publication failed: %v", err)
			}
		}
		require.Zero(t, s.policyPublications)
	}()
	event := Event{Name: reviewEvent, Data: "{}"}
	for range maxConcurrentPolicyPublications {
		go func() { done <- s.Publish(t.Context(), reviewApp, []string{reviewPrivate}, event, "") }()
	}
	for range maxConcurrentPolicyPublications {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("protected publication did not reach the authorizer")
		}
	}

	require.ErrorIs(t, s.Publish(t.Context(), reviewApp, []string{reviewPublic, reviewPrivate}, event, ""), ErrUnavailable)
	require.Empty(t, public.socket.queue)
	require.NoError(t, s.Publish(t.Context(), reviewApp, []string{reviewPublic}, event, ""))
	require.Len(t, public.socket.queue, 1)
}

func TestNewerEventDecisionCannotUseOlderChannelGrant(t *testing.T) {
	t.Parallel()
	for _, eventAllowed := range []bool{true, false} {
		t.Run(fmt.Sprintf("eventAllowed=%t", eventAllowed), func(t *testing.T) {
			t.Parallel()
			var requestedMinimum uint64
			s, app := newPolicyTestServer(t, func(_ context.Context, requests []AccessRequest) ([]AccessDecision, error) {
				req := requests[0]
				if req.Event == nil {
					requestedMinimum = req.MinGeneration
				}
				return []AccessDecision{{
					Allowed: req.Event != nil && eventAllowed, Generation: 2, TTL: time.Minute, CheckEvent: true,
				}}, nil
			})
			sub := addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
			require.NoError(t, s.Publish(t.Context(), reviewApp, []string{reviewPrivate}, Event{Name: reviewEvent, Data: "{}"}, ""))

			// No control-plane invalidation arrived. The publication still
			// cannot use a channel grant issued at an older generation.
			require.Empty(t, sub.socket.queue)
			if eventAllowed {
				// The new event approval triggers a channel check inline.
				require.EqualValues(t, 2, requestedMinimum)
				require.True(t, sub.closed)
				return
			}
			require.True(t, sub.paused)
			require.EqualValues(t, 2, sub.minGeneration)
			require.Len(t, app.wake, 1)

			work, _ := s.due(app, time.Now())
			require.Len(t, work, 1)
			start, decisions, err := s.authorize(t.Context(), app, []AccessRequest{work[0].request})
			require.NoError(t, err)
			require.EqualValues(t, 2, requestedMinimum)
			s.finishRenewal(work, start, decisions, err)
			require.True(t, sub.closed)
			require.Empty(t, sub.socket.queue)
		})
	}
}

func TestNewerEventDecisionContinuesForUnaffectedSubscriber(t *testing.T) {
	t.Parallel()
	var eventBatches, renewalBatches int
	s, app := newPolicyTestServer(t, func(_ context.Context, requests []AccessRequest) ([]AccessDecision, error) {
		business := requests[0].Event != nil
		if business {
			eventBatches++
		} else {
			renewalBatches++
		}
		result := make([]AccessDecision, len(requests))
		for i, req := range requests {
			require.Equal(t, business, req.Event != nil)
			if !business {
				require.EqualValues(t, 2, req.MinGeneration)
			}
			result[i] = AccessDecision{
				Allowed: business || req.Principal == "2.1", Generation: 2, TTL: time.Minute, CheckEvent: true,
			}
		}
		return result, nil
	})
	affected := addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
	unaffected := addPolicyTestSubscription(app, reviewPrivate, "2.1", true)

	// The event observes generation 2 before this gateway receives any
	// notification. Channel renewal must filter the affected subscriber
	// without dropping the first event for the unaffected subscriber.
	require.NoError(t, s.Publish(t.Context(), reviewApp, []string{reviewPrivate}, Event{Name: reviewEvent, Data: "{}"}, ""))
	require.Equal(t, 1, eventBatches)
	require.Equal(t, 1, renewalBatches)
	require.True(t, affected.closed)
	require.Empty(t, affected.socket.queue)
	require.EqualValues(t, 2, unaffected.generation)
	delivery, ok := s.takeFrame(unaffected.socket)
	require.True(t, ok)
	require.True(t, s.canWrite(delivery))
	require.Contains(t, string(delivery.payload), reviewEvent)

	require.NoError(t, s.Publish(t.Context(), reviewApp, []string{reviewPrivate}, Event{Name: reviewEvent, Data: "{}"}, ""))
	require.Equal(t, 2, eventBatches)
	require.Equal(t, 1, renewalBatches, "an up-to-date channel grant needs no extra check")
}
