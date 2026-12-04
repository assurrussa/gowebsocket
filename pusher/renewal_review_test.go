//nolint:testpackage // This test exercises aligned lease deadlines without opening network sockets.
package pusher

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSuspendedSubscriptionRecoversOnlyWithFreshGrant(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		queuePressure bool
		denied        bool
	}{
		{name: "expired"},
		{name: "overflowed", queuePressure: true},
		{name: "denied after expiry", denied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				testSuspendedRecovery(t, tc.queuePressure, tc.denied)
			})
		})
	}
}

func testSuspendedRecovery(t *testing.T, queuePressure, denied bool) {
	t.Helper()
	const room = "presence-recovery"
	var offline atomic.Bool
	var deny atomic.Bool
	s, err := New(Config{
		MaxQueuedMessages: 2, Apps: []App{{
			ID: reviewApp, Key: reviewKey, Secret: reviewSecret, Protected: true,
			Authorize: func(_ context.Context, requests []AccessRequest) ([]AccessDecision, error) {
				if offline.Load() {
					return nil, ErrUnavailable
				}
				decisions := make([]AccessDecision, len(requests))
				for i := range decisions {
					decisions[i] = AccessDecision{Allowed: !deny.Load(), TTL: 2 * time.Second, Generation: 1}
				}
				return decisions, nil
			},
		}},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Shutdown(t.Context())) }()
	app := s.byID[reviewApp]
	c := writerSocket(s, app, "1.2")
	c.stop = func() {}
	peer := writerSocket(s, app, "2.3")
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		app.sockets[c.id] = c
		require.NoError(t, s.join(&subscription{socket: peer, name: room, userID: "observer"}))
	}()
	member := `{"user_id":"subscriber"}`
	require.NoError(t, s.Register(Binding{
		AppID: reviewApp, SocketID: c.id, Channel: room, Principal: "subscriber",
		SessionRef: "recovery-test-session", PresenceUserID: "subscriber", Generation: 1,
	}))
	auth := reviewKey + ":" + string(sign(reviewSecret, c.id+":"+room+":"+member))
	require.NoError(t, s.subscribe(t.Context(), c, channelCommand{Channel: room, Auth: auth, ChannelData: member}))
	require.NoError(t, s.subscribe(t.Context(), c, channelCommand{Channel: reviewPublic}))
	for _, sock := range []*socket{c, peer} {
		for range 2 {
			_, ok := s.takeFrame(sock)
			require.True(t, ok)
		}
	}

	offline.Store(true)
	publish := func(channelName, eventName string) {
		require.NoError(t, s.Publish(t.Context(), reviewApp, []string{channelName}, Event{Name: eventName, Data: "{}"}, ""))
	}
	if queuePressure {
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		require.True(t, c.subs[room].paused)
		for _, name := range []string{"queued-first", "queued-second"} {
			publish(room, name)
			f, ok := s.takeFrame(peer)
			require.True(t, ok)
			require.Contains(t, string(f.payload), name)
		}
	} else {
		time.Sleep(3 * time.Second)
	}
	publish(reviewPublic, "still-public")
	synctest.Wait()

	require.Contains(t, c.subs, room, "the socket keeps a bounded slot for reauthorization")
	require.Nil(t, c.subs[room].topic, "the suspended channel is out of fanout and presence")
	require.False(t, c.retry)
	require.NotContains(t, app.channels[room].members, "subscriber")
	f, ok := s.takeFrame(peer)
	require.True(t, ok)
	require.Contains(t, string(f.payload), "pusher_internal:member_removed")
	f, ok = s.takeFrame(c)
	require.True(t, ok)
	require.Contains(t, string(f.payload), "still-public")

	publish(room, "during-outage")
	f, ok = s.takeFrame(peer)
	require.True(t, ok)
	require.Contains(t, string(f.payload), "during-outage")
	_, ok = s.takeFrame(c)
	require.False(t, ok)

	deny.Store(denied)
	offline.Store(false)
	time.Sleep(2 * time.Second)
	synctest.Wait()
	_, ok = s.takeFrame(peer)
	require.False(t, ok, "no duplicate departure or rejoin from the old socket")
	if denied {
		require.NotContains(t, c.subs, room)
		require.False(t, c.retry)
		return
	}
	require.True(t, c.retry)
	require.ErrorIs(t, c.writeFrame(&recordingWriter{}), errRetrySocket)
}

func TestShortChannelGrantsRenewBetweenMaintenanceTicks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var checks atomic.Int64
		s := newHTTPPolicyTestServer(t, func(_ context.Context, requests []AccessRequest) ([]AccessDecision, error) {
			checks.Add(1)
			time.Sleep(20 * time.Millisecond)
			return []AccessDecision{{Allowed: true, Generation: requests[0].MinGeneration, TTL: 150 * time.Millisecond}}, nil
		})
		app := s.byID[reviewApp]
		c := writerSocket(s, app, "1.1")
		c.stop = func() {}
		s.mu.Lock()
		app.sockets[c.id] = c
		s.mu.Unlock()

		cmd := registerRecoveryBinding(t, s, c, reviewPrivate)
		require.NoError(t, s.subscribe(t.Context(), c, cmd))
		time.Sleep(400 * time.Millisecond)
		synctest.Wait()

		s.mu.Lock()
		sub := c.subs[reviewPrivate]
		live := sub != nil && sub.topic != nil && sub.canDeliver(time.Now()) && !c.retry
		s.mu.Unlock()
		require.True(t, live, "a fresh grant must keep the subscription connected through repeated renewals")
		require.Greater(t, checks.Load(), int64(4), "renewals should run between the 100ms maintenance ticks")
	})
}

func TestActiveChannelRetriesBeforeItsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const room = "presence-timed-retry"
		const memberID = "timed-retry-subscriber"
		start := time.Now()
		var calls []time.Duration
		s := newHTTPPolicyTestServer(t, func(context.Context, []AccessRequest) ([]AccessDecision, error) {
			calls = append(calls, time.Since(start))
			call := len(calls)
			if call > 1 {
				time.Sleep(60 * time.Millisecond)
			}
			if call == 2 {
				return nil, ErrUnavailable
			}
			return []AccessDecision{{Allowed: true, Generation: 1, TTL: 800 * time.Millisecond}}, nil
		})
		app := s.byID[reviewApp]
		c := writerSocket(s, app, "1.1")
		c.stop = func() {}
		s.mu.Lock()
		app.sockets[c.id] = c
		s.mu.Unlock()

		require.NoError(t, s.Register(Binding{
			AppID: reviewApp, SocketID: c.id, Channel: room, Generation: 1,
			Principal: memberID, SessionRef: "timed-retry-session", PresenceUserID: memberID,
		}))
		member := `{"user_id":"` + memberID + `"}`
		auth := reviewKey + ":" + string(sign(reviewSecret, c.id+":"+room+":"+member))
		require.NoError(t, s.subscribe(t.Context(), c, channelCommand{Channel: room, Auth: auth, ChannelData: member}))
		time.Sleep(790 * time.Millisecond)
		synctest.Wait()

		require.Equal(t, []time.Duration{0, 300 * time.Millisecond, 610 * time.Millisecond}, calls)
		require.False(t, c.retry)
		require.True(t, c.subs[room].canDeliver(time.Now()))
		require.Contains(t, app.channels[room].members, memberID)
	})
}

func TestAlignedSubscriptionsRenewBeforeTheirDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const appID, topic = "tenant", "private-orders"
		const subscribers = 1000
		const initialTTL = 20 * time.Second

		var checked atomic.Int64
		s, err := New(Config{Apps: []App{{
			ID: appID, Key: "key", Secret: "secret", Protected: true,
			Authorize: func(ctx context.Context, requests []AccessRequest) ([]AccessDecision, error) {
				if len(requests) > batchSize {
					return nil, errors.New("authorization batch exceeds the service limit")
				}
				// A successful authorizer with 1.5s latency can handle this
				// load, but eight serial calls would outlast the 5s margin.
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(1500 * time.Millisecond):
				}
				decisions := make([]AccessDecision, len(requests))
				for i := range decisions {
					decisions[i] = AccessDecision{Allowed: true, Generation: 2, TTL: time.Minute}
				}
				checked.Add(int64(len(requests)))
				return decisions, nil
			},
		}}})
		require.NoError(t, err)
		defer func() { require.NoError(t, s.Shutdown(t.Context())) }()

		app := s.byID[appID]
		start := time.Now()
		initial := AccessDecision{Allowed: true, Generation: 1, TTL: initialTTL}
		s.mu.Lock()
		for i := range subscribers {
			id := strconv.Itoa(i)
			conn := &socket{
				app: app, id: id, stop: func() {},
				wake: make(chan struct{}, 1), subs: make(map[string]*subscription),
			}
			sub := &subscription{
				socket: conn, name: topic,
				binding: Binding{AppID: appID, SocketID: id, Channel: topic, Principal: id},
			}
			s.setGrant(sub, start, initial)
			if err := s.join(sub); err != nil {
				s.mu.Unlock()
				t.Fatalf("join subscription %d: %v", i, err)
			}
			app.sockets[id] = conn
		}
		s.mu.Unlock()

		time.Sleep(initialTTL)
		synctest.Wait()
		s.mu.Lock()
		var live int
		if channel := app.channels[topic]; channel != nil {
			for _, sub := range channel.subscriptions {
				if sub.generation == 2 && sub.canDeliver(time.Now()) {
					live++
				}
			}
		}
		s.mu.Unlock()
		require.Equal(t, subscribers, live, "all subscriptions must survive crossing the original deadline")
		require.EqualValues(t, subscribers, checked.Load(), "each subscription renewed once")
	})
}

func TestStaggeredOrdinaryChannelGrantsRenewInBatches(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const subscriptions = 100
		const ttl = time.Minute
		var calls, checked atomic.Int64
		s := newHTTPPolicyTestServer(t, func(_ context.Context, requests []AccessRequest) ([]AccessDecision, error) {
			calls.Add(1)
			checked.Add(int64(len(requests)))
			decisions := make([]AccessDecision, len(requests))
			for i := range decisions {
				decisions[i] = AccessDecision{Allowed: true, Generation: 2, TTL: ttl, CheckEvent: true}
			}
			return decisions, nil
		})
		app := s.byID[reviewApp]
		initial := AccessDecision{Allowed: true, Generation: 1, TTL: ttl, CheckEvent: true}
		for i := range subscriptions {
			s.mu.Lock()
			sub := addPolicyTestSubscription(app, reviewPrivate, "1."+strconv.Itoa(i), true)
			s.setGrant(sub, time.Now(), initial)
			s.mu.Unlock()
			time.Sleep(s.cfg.RefreshInterval / subscriptions)
		}

		time.Sleep(ttl)
		synctest.Wait()
		s.mu.Lock()
		var live int
		for _, sub := range app.channels[reviewPrivate].subscriptions {
			if sub.generation == 2 && sub.canDeliver(time.Now()) {
				live++
			}
		}
		s.mu.Unlock()
		require.Equal(t, subscriptions, live, "all subscriptions must survive crossing their original deadlines")
		require.EqualValues(t, subscriptions, checked.Load(), "each subscription renewed once")
		require.LessOrEqual(t, calls.Load(), int64(2), "one maintenance interval of ordinary grants fits in two batches")
	})
}

type renewalLimitAction int

const (
	releaseRenewalSlot renewalLimitAction = iota
	cancelRenewalCaller
	shutDownWhileWaiting
)

func TestPublicationRenewalSharesBackgroundLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		action renewalLimitAction
	}{
		{name: "proceeds when a renewal finishes", action: releaseRenewalSlot},
		{name: "caller cancels while all renewal slots are full", action: cancelRenewalCaller},
		{name: "server shuts down while all renewal slots are full", action: shutDownWhileWaiting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				testPublicationRenewalLimit(t, tc.action)
			})
		})
	}
}

func testPublicationRenewalLimit(t *testing.T, action renewalLimitAction) {
	t.Helper()
	const limit = 8
	const target = "private-update"
	var background, stoppedBackground, eventChecks, eventRenewals atomic.Int64
	release := make(chan struct{}, 1)
	finishCanceled := make(chan struct{})
	finishCanceledRenewals := sync.OnceFunc(func() { close(finishCanceled) })
	defer finishCanceledRenewals()
	s := newHTTPPolicyTestServer(t, func(ctx context.Context, requests []AccessRequest) ([]AccessDecision, error) {
		switch {
		case requests[0].Event != nil:
			eventChecks.Add(1)
		case requests[0].Channel == target:
			eventRenewals.Add(1)
		default:
			background.Add(1)
			defer background.Add(-1)
			select {
			case <-release:
			case <-ctx.Done():
				stoppedBackground.Add(1)
				<-finishCanceled
				return nil, ctx.Err()
			}
		}
		decisions := make([]AccessDecision, len(requests))
		for i := range decisions {
			decisions[i] = AccessDecision{Allowed: true, Generation: 2, TTL: time.Minute, CheckEvent: true}
		}
		return decisions, nil
	})
	app := s.byID[reviewApp]
	s.mu.Lock()
	for i := range limit * batchSize {
		sub := addPolicyTestSubscription(app, reviewPrivate, "1."+strconv.Itoa(i), true)
		sub.scheduleAuthorization(1, time.Now())
	}
	sub := addPolicyTestSubscription(app, target, "2.1", true)
	s.mu.Unlock()
	notify(app.wake)
	synctest.Wait()
	require.EqualValues(t, limit, background.Load())

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	event := Event{Name: reviewEvent, Data: "{}"}
	published := make(chan error, 1)
	go func() { published <- s.Publish(ctx, reviewApp, []string{target}, event, "") }()
	synctest.Wait()
	require.EqualValues(t, 1, eventChecks.Load(), "the event lookup has its own authorization path")
	require.Zero(t, eventRenewals.Load(), "the publication must wait for a channel renewal slot")
	require.Empty(t, published)

	shutdown := make(chan error, 1)
	switch action {
	case releaseRenewalSlot:
		release <- struct{}{}
	case cancelRenewalCaller:
		cancel()
	case shutDownWhileWaiting:
		go func() { shutdown <- s.Shutdown(t.Context()) }()
	}
	synctest.Wait()
	require.Len(t, published, 1, "the publication must finish after a slot opens or its context is canceled")
	require.NoError(t, <-published)

	switch action {
	case releaseRenewalSlot:
		require.EqualValues(t, limit-1, background.Load())
		require.EqualValues(t, 1, eventRenewals.Load())
		f, ok := s.takeFrame(sub.socket)
		require.True(t, ok)
		require.Contains(t, string(f.payload), event.Name)
	case cancelRenewalCaller:
		require.EqualValues(t, limit, background.Load())
		require.Zero(t, eventRenewals.Load())
		require.False(t, sub.refreshing)
		require.Empty(t, sub.socket.queue)
	case shutDownWhileWaiting:
		require.EqualValues(t, limit, background.Load())
		require.EqualValues(t, limit, stoppedBackground.Load(), "shutdown must cancel all held renewals")
		require.Zero(t, eventRenewals.Load())
		require.Empty(t, shutdown, "shutdown must join the held renewals")
		finishCanceledRenewals()
		synctest.Wait()
		require.Len(t, shutdown, 1)
		require.NoError(t, <-shutdown)
	}
}
