//nolint:testpackage // This test exercises aligned lease deadlines without opening network sockets.
package pusher

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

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
