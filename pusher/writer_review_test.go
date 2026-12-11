//nolint:testpackage // The barrier runs the socket writer with a controlled transport.
package pusher

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	writerSubject  = "anna"
	writerObserver = "boris"
)

func nilAuthorizer(context.Context, []AccessRequest) ([]AccessDecision, error) {
	return nil, ErrUnavailable
}

type recordingWriter struct {
	frames   [][]byte
	deadline time.Time
	release  chan struct{}
	prepare  chan struct{}
}

func (w *recordingWriter) SetWriteDeadline(until time.Time) error {
	if w.prepare != nil {
		<-w.prepare
	}
	w.deadline = until
	return nil
}

func (w *recordingWriter) WriteMessage(_ int, payload []byte) error {
	if w.release != nil {
		<-w.release
	}
	w.frames = append(w.frames, payload)
	return nil
}

func writerSocket(s *Server, app *application, id string) *socket {
	return &socket{
		server: s, app: app, id: id, wake: make(chan struct{}, 1),
		subs: make(map[string]*subscription), bindings: make(map[string]registration),
	}
}

func TestInvalidationJoinsOnlyCommittedAffectedWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, app := newPolicyTestServer(t, nilAuthorizer)
		c := writerSocket(s, app, "1.2")
		sub := &subscription{
			socket: c, name: reviewPrivate, generation: 1,
			deadline: time.Now().Add(time.Second), binding: Binding{Principal: writerSubject, SessionRef: writerSession},
		}
		require.NoError(t, s.join(sub))
		w := &recordingWriter{release: make(chan struct{})}
		writeResult := make(chan error, 1)
		go func() { writeResult <- c.writeFrame(w) }()
		synctest.Wait()
		require.Equal(t, sub.deadline, w.deadline)
		// Removing the subscription must not detach its already committed write
		// from the revocation barrier.
		s.mu.Lock()
		s.remove(sub)
		s.mu.Unlock()
		require.NoError(t, s.Invalidate(Invalidation{AppID: reviewApp, Principal: writerObserver, MinGeneration: 2}))
		done := make(chan error, 2)
		for range 2 {
			go func() {
				done <- s.Invalidate(Invalidation{AppID: reviewApp, Principal: writerSubject, MinGeneration: 2})
			}()
		}
		synctest.Wait()
		require.Empty(t, done)
		close(w.release)
		require.NoError(t, <-writeResult)
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		require.Empty(t, app.principals)
	})
}

func TestInvalidationDuringWriterPreparationKeepsUncommittedAcknowledgement(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, app := newPolicyTestServer(t, nilAuthorizer)
		c := writerSocket(s, app, "1.2")
		sub := &subscription{
			socket: c, name: reviewPrivate, generation: 1,
			deadline: time.Now().Add(time.Minute), binding: Binding{Principal: writerSubject},
		}
		require.NoError(t, s.join(sub))
		w := &recordingWriter{prepare: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- c.writeFrame(w) }()
		synctest.Wait()
		require.Equal(t, 1, sub.queuedMessages)
		require.NoError(t, s.Invalidate(Invalidation{AppID: reviewApp, Principal: writerSubject, MinGeneration: 2}))
		close(w.prepare)
		require.NoError(t, <-result)
		require.Empty(t, w.frames)
		require.Equal(t, 1, sub.queuedMessages)
		answer := AccessDecision{Allowed: true, TTL: time.Minute, Generation: 2}
		s.finishRenewal([]renewal{{sub: sub, version: sub.version}}, time.Now(), []AccessDecision{answer}, nil)
		require.NoError(t, c.writeFrame(w))
		require.Len(t, w.frames, 1)
		require.Contains(t, string(w.frames[0]), eventSubscribed)
		require.Zero(t, sub.queuedMessages)
	})
}

func TestPausedWriterRetainsAcknowledgementAndRoster(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	c := writerSocket(s, app, "1.2")
	sub := &subscription{
		socket: c, name: "presence-room", userID: writerSubject, generation: 1,
		deadline: time.Now().Add(time.Minute), binding: Binding{Principal: writerSubject, SessionRef: writerSession},
	}
	require.NoError(t, s.join(sub))
	peer := &subscription{socket: writerSocket(s, app, "2.3"), name: sub.name, userID: writerObserver}
	require.NoError(t, s.join(peer))
	s.remove(peer)
	public := &subscription{socket: c, name: reviewPublic}
	require.NoError(t, s.join(public))

	require.NoError(t, s.Invalidate(Invalidation{AppID: reviewApp, Principal: writerSubject, MinGeneration: 2}))
	w := new(recordingWriter)
	require.NoError(t, c.writeFrame(w))
	require.NoError(t, c.writeFrame(w))
	require.Len(t, w.frames, 1)
	require.Contains(t, string(w.frames[0]), reviewPublic)
	require.Equal(t, 3, sub.queuedMessages)

	decision := AccessDecision{Allowed: true, Generation: 2, TTL: time.Minute}
	s.finishRenewal([]renewal{{sub: sub, version: sub.version - 1}}, time.Now(), []AccessDecision{decision}, nil)
	require.NoError(t, c.writeFrame(w))
	require.Len(t, w.frames, 1)
	s.finishRenewal([]renewal{{sub: sub, version: sub.version}}, time.Now(), []AccessDecision{decision}, nil)
	require.NoError(t, s.Invalidate(Invalidation{AppID: reviewApp, Principal: writerSubject, MinGeneration: 2}))
	for range 3 {
		require.NoError(t, c.writeFrame(w))
	}
	require.Len(t, w.frames, 4)
	for i, event := range []string{eventSubscribed, "pusher_internal:member_added", "pusher_internal:member_removed"} {
		var wire wireFrame
		require.NoError(t, json.Unmarshal(w.frames[i+1], &wire))
		require.Equal(t, sub.name, wire.Channel)
		require.Equal(t, event, wire.Event)
	}
}

func TestExpiredPresenceRejoinUpdatesObserver(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	const room = "presence-room"
	member := func(id string) *subscription {
		return &subscription{socket: writerSocket(s, app, id), name: room, userID: id}
	}
	old := member(writerSubject)
	require.NoError(t, s.join(old))
	old.deadline = time.Now().Add(-time.Second)
	observer := member(writerObserver)
	require.NoError(t, s.join(observer))
	require.True(t, old.closed)
	replacement := member(writerSubject)
	require.NoError(t, s.join(replacement))
	w := new(recordingWriter)
	require.NoError(t, observer.socket.writeFrame(w))
	require.NoError(t, observer.socket.writeFrame(w))
	require.Len(t, w.frames, 2)
	require.NotContains(t, string(w.frames[0]), writerSubject)
	require.Contains(t, string(w.frames[1]), "member_added")
	require.Contains(t, string(w.frames[1]), writerSubject)
}

func TestPresenceCapacityCountsCurrentDistinctMembers(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	s.cfg.MaxQueuedMessages = 2 * maxPresenceMembers
	const room = "presence-capacity"
	member := func(socketID, userID string) *subscription {
		return &subscription{socket: writerSocket(s, app, socketID), name: room, userID: userID}
	}
	var first *subscription
	for i := range maxPresenceMembers {
		sub := member(strconv.Itoa(i), strconv.Itoa(i))
		require.NoError(t, s.join(sub))
		if i == 0 {
			first = sub
		}
	}
	secondTab := member("extra-tab", first.userID)
	require.NoError(t, s.join(secondTab))
	next := member("new-socket", "new-user")
	require.ErrorIs(t, s.join(next), errRetrySubscription)
	first.deadline = time.Now().Add(-time.Second)
	require.ErrorIs(t, s.join(next), errRetrySubscription)
	require.True(t, first.closed)
	secondTab.overflow = true
	require.NoError(t, s.join(next))
	require.True(t, secondTab.closed)
	require.Len(t, next.topic.members, maxPresenceMembers)
}

func TestInvalidationIdentityLimitsBeforeFloorMutation(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	maximum := strings.Repeat("a", maxIdentityBytes)
	for _, field := range []string{"principal", "session"} {
		for _, value := range []string{maximum, maximum + "b"} {
			msg := Invalidation{AppID: reviewApp, MinGeneration: 1}
			if field == "principal" {
				msg.Principal = value
			} else {
				msg.SessionRef = value
			}
			err := s.Invalidate(msg)
			if len(value) > maxIdentityBytes {
				require.ErrorIs(t, err, ErrInvalid)
			} else {
				require.NoError(t, err)
			}
		}
	}
	require.Equal(t, map[string]uint64{maximum: 1}, app.principalFloors)
	require.Equal(t, map[string]uint64{maximum: 1}, app.sessionFloors)
}
