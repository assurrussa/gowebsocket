//nolint:testpackage // The tests advance the writer queue without involving network scheduling.
package pusher

import (
	"context"
	"crypto/md5" //nolint:gosec // Pusher signs the body checksum inside HMAC-SHA256.
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	reviewDataKey = "data"
	reviewNameKey = "name"
)

func publishReviewHTTP(t *testing.T, s *Server, event string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{reviewNameKey: event, reviewDataKey: "{}", "channel": reviewPrivate})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, postReviewPublication(t, s, body))
}

func postReviewPublication(t *testing.T, s *Server, body []byte) int {
	t.Helper()
	settings := s.byID[reviewApp].settings
	digest := md5.Sum(body) //nolint:gosec // Same wire signature as a Reverb publisher.
	path := "/apps/" + reviewApp + "/events"
	query := url.Values{
		"auth_key": {settings.Key}, "auth_version": {"1.0"},
		"auth_timestamp": {strconv.FormatInt(time.Now().Unix(), 10)},
		"body_md5":       {hex.EncodeToString(digest[:])},
	}
	query.Set("auth_signature", string(sign(settings.Secret, "POST\n"+path+"\n"+query.Encode())))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, path+"?"+query.Encode(), strings.NewReader(string(body)))
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w.Code
}

func allowReviewEvent(req AccessRequest) []AccessDecision {
	return []AccessDecision{{Allowed: true, Generation: req.MinGeneration, TTL: time.Minute, CheckEvent: true}}
}

func TestPublicationRejectsOversizedWireFrameBeforeFanout(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	s.cfg.MaxMessageBytes = 1024
	s.cfg.MaxEventBytes = 64
	event := Event{Name: reviewEvent, Data: strings.Repeat("<", 30)}
	smallFrame := encode(event.Name, reviewPublic, event.Data)
	s.cfg.MaxQueuedBytes = len(smallFrame)
	channels := []string{reviewPublic, reviewPrivate}
	ordinary := addPolicyTestSubscription(app, reviewPublic, "1.1", false)
	protected := addPolicyTestSubscription(app, reviewPrivate, "2.1", true)

	require.ErrorIs(t, s.Publish(t.Context(), reviewApp, channels, event, ""), ErrInvalid)
	body, err := json.Marshal(map[string]any{reviewNameKey: event.Name, reviewDataKey: event.Data, "channels": channels})
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, postReviewPublication(t, s, body))
	for _, sub := range []*subscription{ordinary, protected} {
		require.Empty(t, sub.socket.queue)
		require.False(t, sub.overflow)
	}
	require.Zero(t, s.policyPublications)

	body, err = json.Marshal(map[string]string{reviewNameKey: event.Name, reviewDataKey: event.Data, "channel": reviewPublic})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, postReviewPublication(t, s, body))
	f, ok := s.takeFrame(ordinary.socket)
	require.True(t, ok)
	require.Equal(t, smallFrame, f.payload)
}

func TestHTTPPublicationReturnsBeforePolicyAndKeepsOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		s := newHTTPPolicyTestServer(t, func(ctx context.Context, req []AccessRequest) ([]AccessDecision, error) {
			if req[0].Event.Name == "first" {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return allowReviewEvent(req[0]), nil
		})
		sub := addPolicyTestSubscription(s.byID[reviewApp], reviewPrivate, "1.1", true)

		publishReviewHTTP(t, s, "first")
		<-started
		publishReviewHTTP(t, s, "second")
		synctest.Wait()

		s.mu.Lock()
		s.enqueue(sub.socket, frame{payload: []byte("pong")})
		s.mu.Unlock()
		f, ok := s.takeFrame(sub.socket)
		require.True(t, ok)
		require.Equal(t, "pong", string(f.payload))
		_, ok = s.takeFrame(sub.socket)
		require.False(t, ok, "the ready second event must wait for the first")

		close(release)
		synctest.Wait()
		for _, event := range []string{"first", "second"} {
			f, ok := s.takeFrame(sub.socket)
			require.True(t, ok)
			require.Contains(t, string(f.payload), event)
		}
		require.Zero(t, s.policyPublications)
	})
}

func TestHTTPPublicationFencesLatePolicyAndJoinsOnShutdown(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		release, stopped := make(chan struct{}), make(chan struct{})
		s := newHTTPPolicyTestServer(t, func(ctx context.Context, req []AccessRequest) ([]AccessDecision, error) {
			if req[0].Event == nil {
				return []AccessDecision{{Generation: req[0].MinGeneration}}, nil
			}
			switch req[0].Event.Name {
			case "late":
				<-release
				return allowReviewEvent(req[0]), nil
			default:
				<-ctx.Done()
				close(stopped)
				return nil, ctx.Err()
			}
		})
		app := s.byID[reviewApp]
		sub := addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
		publishReviewHTTP(t, s, "late")
		synctest.Wait()
		require.NoError(t, s.Invalidate(Invalidation{AppID: reviewApp, Principal: sub.socket.id}))
		close(release)
		synctest.Wait()
		_, ok := s.takeFrame(sub.socket)
		require.False(t, ok)

		// This job stays in the authorizer until the server cancels it.
		s.mu.Lock()
		addPolicyTestSubscription(app, reviewPrivate, "2.1", true)
		s.mu.Unlock()
		publishReviewHTTP(t, s, "shutdown")
		synctest.Wait()
		require.NoError(t, s.Shutdown(t.Context()))
		select {
		case <-stopped:
		default:
			t.Fatal("shutdown returned before the authorization callback exited")
		}
		require.Zero(t, s.policyPublications)
	})
}

func TestPendingPolicyCannotOverflowNeighbor(t *testing.T) {
	t.Parallel()
	s := &Server{cfg: Config{MaxQueuedMessages: 1, MaxQueuedBytes: 64}}
	app := &application{maintenance: make(chan struct{}, 1)}
	sock := &socket{app: app, wake: make(chan struct{}, 1)}
	protected, ordinary := &subscription{socket: sock}, &subscription{socket: sock}
	slot := &pendingPublication{}
	require.True(t, s.enqueue(sock, frame{payload: []byte("pending"), sub: protected, pending: slot}))
	require.True(t, s.enqueue(sock, frame{payload: []byte("ordinary"), sub: ordinary}))
	require.True(t, slot.discarded)
	require.False(t, protected.overflow)
	require.False(t, ordinary.overflow)
	require.Equal(t, 1, app.queue.QueuedFrames)
	f, ok := s.takeFrame(sock)
	require.True(t, ok)
	require.Equal(t, "ordinary", string(f.payload))
}

func TestPendingPolicyCannotEvictItsRecipient(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	s.cfg.MaxQueuedMessages = 1
	s.cfg.MaxQueuedBytes = 64
	sub := addPolicyTestSubscription(app, reviewPrivate, "1.1", true)
	sock := sub.socket
	require.True(t, s.enqueue(sock, frame{payload: []byte("ack"), sub: sub}))
	newPending := func(payload string) frame {
		return frame{payload: []byte(payload), sub: sub, pending: &pendingPublication{version: sub.version}}
	}
	require.False(t, s.enqueue(sock, newPending("no space")))
	require.False(t, sub.overflow)
	ack, ok := s.takeFrame(sock)
	require.True(t, ok)
	require.Equal(t, "ack", string(ack.payload))

	require.False(t, s.enqueue(sock, newPending(strings.Repeat("x", s.cfg.MaxQueuedBytes+1))))
	require.False(t, sub.overflow)
	require.Empty(t, sock.queue)
}

func newHTTPPolicyTestServer(t *testing.T, authorize func(context.Context, []AccessRequest) ([]AccessDecision, error)) *Server {
	t.Helper()
	s, err := New(Config{Apps: []App{{
		ID: reviewApp, Key: reviewKey, Secret: reviewSecret, Protected: true, Authorize: authorize,
	}}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Shutdown(context.Background())) })
	return s
}
