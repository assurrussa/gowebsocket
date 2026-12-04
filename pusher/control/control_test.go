package control_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher"
	"github.com/assurrussa/gowebsocket/pusher/control"
)

const (
	appOne   = "one"
	appTwo   = "two"
	tokenOne = "example-test-only-token-for-app-one"
	tokenTwo = "example-test-only-token-for-app-two"
)

func TestGatewayEventDataLimitFitsFullAuthorizationBatch(t *testing.T) {
	t.Parallel()
	// Use the gateway's longest IDs and fields that expand when JSON encoded.
	appID := strings.Repeat("a", 128)
	event := &pusher.Event{Name: strings.Repeat("<", 200), Data: strings.Repeat("<", control.MaxEventDataBytes)}
	request := pusher.AccessRequest{
		AppID: appID, SocketID: "4294967295.4294967295", Channel: "presence-" + strings.Repeat("c", 191),
		Principal: strings.Repeat("<", 512), SessionRef: strings.Repeat("<", 512),
		PresenceUserID: strings.Repeat("<", 128), MinGeneration: ^uint64(0), Event: event,
	}
	requests := make([]pusher.AccessRequest, control.MaxBatch)
	for i := range requests {
		requests[i] = request
	}
	authorize := func(_ context.Context, batch []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
		return make([]pusher.AccessDecision, len(batch)), nil
	}
	handler, err := control.NewAuthorizationHandler(appID, tokenOne, authorize)
	require.NoError(t, err)
	server := httptest.NewServer(handler)
	defer server.Close()
	client, err := control.NewClient(server.URL, appID, tokenOne)
	require.NoError(t, err)
	decisions, err := client.Authorize(t.Context(), requests)
	require.NoError(t, err)
	require.Len(t, decisions, control.MaxBatch)
}

func TestInvalidationWaitsForACommittedWrite(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Leave room for the full WebSocket write budget and control overhead.
		select {
		case <-time.After(2100 * time.Millisecond):
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	client, err := control.NewClient(server.URL, appOne, tokenOne)
	require.NoError(t, err)
	require.NoError(t, client.Invalidate(t.Context(), pusher.Invalidation{AppID: appOne, Principal: "member"}))
}

type registry struct {
	mu            sync.Mutex
	bindings      []pusher.Binding
	invalidations []pusher.Invalidation
}

func (r *registry) Register(binding pusher.Binding) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bindings = append(r.bindings, binding)
	return nil
}

func (r *registry) Invalidate(invalidation pusher.Invalidation) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.invalidations = append(r.invalidations, invalidation)
	return nil
}

func (*registry) QueueStats(appID string) (pusher.QueueStats, bool) {
	return pusher.QueueStats{PeakFrames: len(appID)}, true
}

func TestRegistryIsolatesApps(t *testing.T) {
	t.Parallel()
	var changes registry
	h, err := control.NewRegistryHandler(&changes, map[string]string{appOne: tokenOne, appTwo: tokenTwo})
	require.NoError(t, err)
	server := httptest.NewServer(h)
	defer server.Close()

	one, err := control.NewClient(server.URL, appOne, tokenOne)
	require.NoError(t, err)
	binding := pusher.Binding{AppID: appOne, SocketID: "12.34", Channel: "private-test"}
	require.NoError(t, one.Register(t.Context(), binding))
	invalidation := pusher.Invalidation{AppID: appOne, Principal: "p", MinGeneration: 3}
	require.NoError(t, one.Invalidate(t.Context(), invalidation))

	wrongToken, err := control.NewClient(server.URL, appTwo, tokenOne)
	require.NoError(t, err)
	require.ErrorContains(t, wrongToken.Invalidate(t.Context(), pusher.Invalidation{AppID: appTwo}), "HTTP 401")
	_, err = wrongToken.QueueStats(t.Context())
	require.ErrorContains(t, err, "HTTP 401")
	queue, err := one.QueueStats(t.Context())
	require.NoError(t, err)
	require.Equal(t, len(appOne), queue.PeakFrames)

	mismatch := httptest.NewRequestWithContext(
		t.Context(), http.MethodPost, control.Prefix+"/apps/one/bindings", strings.NewReader(`{"appId":"two"}`),
	)
	mismatch.Header.Set("Authorization", "Bearer "+tokenOne)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, mismatch)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	changes.mu.Lock()
	defer changes.mu.Unlock()
	require.Equal(t, []pusher.Binding{binding}, changes.bindings)
	require.Equal(t, []pusher.Invalidation{invalidation}, changes.invalidations)
}

func TestAuthorizeBatchKeepsEventAndDecisions(t *testing.T) {
	t.Parallel()
	event := &pusher.Event{Name: "item.changed", Data: `{"id":1}`}
	requests := []pusher.AccessRequest{
		{AppID: appOne, SocketID: "12.34", Principal: "anne", MinGeneration: 4, Event: event},
		{AppID: appOne, SocketID: "56.78", Principal: "bob", MinGeneration: 5, Event: event},
	}
	expected := []pusher.AccessDecision{{Generation: 4, Unavailable: true}, {Allowed: true, Generation: 5, TTL: 3 * time.Second}}
	seen := make(chan []pusher.AccessRequest, 1)
	h, err := control.NewAuthorizationHandler(appOne, tokenOne,
		func(_ context.Context, batch []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
			seen <- batch
			return expected, nil
		})
	require.NoError(t, err)
	server := httptest.NewServer(h)
	defer server.Close()
	client, err := control.NewClient(server.URL, appOne, tokenOne)
	require.NoError(t, err)
	decisions, err := client.Authorize(t.Context(), requests)
	require.NoError(t, err)
	require.Equal(t, expected, decisions)
	require.Equal(t, requests, <-seen)

	tooMany := make([]pusher.AccessRequest, control.MaxBatch+1)
	_, err = client.Authorize(t.Context(), tooMany)
	require.ErrorContains(t, err, "invalid authorization batch")
}

func TestServiceRejectsOversizedAndUnavailableRequests(t *testing.T) {
	t.Parallel()
	h, err := control.NewAuthorizationHandler(appOne, tokenOne,
		func(context.Context, []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
			return nil, errors.New("backend unavailable")
		})
	require.NoError(t, err)

	path := control.Prefix + "/apps/one/authorize"
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(`{"requests":[{"appId":"one"}]}`))
	req.Header.Set("Authorization", "Bearer "+tokenOne)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.NotContains(t, rec.Body.String(), "backend unavailable")

	prefix := strings.NewReader(`{"requests":[{"appId":"one","channel":"`)
	large := io.MultiReader(prefix, strings.NewReader(strings.Repeat("a", 3<<20)))
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, large)
	req.Header.Set("Authorization", "Bearer "+tokenOne)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
}
