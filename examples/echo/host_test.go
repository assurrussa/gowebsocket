package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher/control"
)

func TestRevokeRetriesWithoutRestoringAccess(t *testing.T) {
	t.Parallel()
	const origin = "http://127.0.0.1:12345"
	var calls atomic.Int32
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != control.Prefix+"/apps/"+appID+"/invalidations" {
			http.NotFound(w, r)
			return
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer gateway.Close()
	client, err := control.NewClient(gateway.URL, appID, strings.Repeat("x", 32))
	require.NoError(t, err)
	d := &demo{control: client}
	handler := d.routes(origin, 0, false, http.NotFoundHandler())
	post := func(path, user string) int {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, origin+path, strings.NewReader("user="+user))
		req.Header.Set("Origin", origin)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}
	require.Equal(t, http.StatusBadGateway, post("/revoke", "alice"))
	require.Equal(t, http.StatusForbidden, post("/broadcasting/auth", "alice"))
	require.Equal(t, http.StatusForbidden, post("/publish", "alice"))
	require.Equal(t, http.StatusForbidden, post("/revoke", "guest"))
	require.Equal(t, http.StatusNoContent, post("/revoke", "alice"))
	require.Equal(t, int32(2), calls.Load())
	require.False(t, d.allowed("alice"))
	require.True(t, d.allowed("bob"))
}
