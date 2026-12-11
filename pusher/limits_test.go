//nolint:testpackage // The tests exercise queue admission with a fixed socket state.
package pusher

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/fasthttp/websocket"
	"github.com/stretchr/testify/require"
)

func TestPublicationDoesNotCountClosingSocketsAgainstPolicyLimit(t *testing.T) {
	t.Parallel()
	s, app := newPolicyTestServer(t, nilAuthorizer)
	s.cfg.MaxQueuedMessages = 1
	s.cfg.MaxMessageBytes = 1024
	ordinary := addPolicyTestSubscription(app, reviewPublic, "1.1", false)
	closing := addPolicyTestSubscription(app, reviewPrivate, "2.1", true)
	ready := frame{payload: []byte("ready"), sub: closing}
	require.True(t, s.enqueue(closing.socket, ready))
	require.False(t, s.enqueue(closing.socket, ready))
	require.True(t, closing.socket.retry)

	s.policyPublications = maxConcurrentPolicyPublications
	channels := []string{reviewPublic, reviewPrivate}
	event := Event{Name: reviewEvent, Data: "{}"}
	body, err := json.Marshal(map[string]any{reviewNameKey: event.Name, reviewDataKey: event.Data, "channels": channels})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, postReviewPublication(t, s, body))
	f, ok := s.takeFrame(ordinary.socket)
	require.True(t, ok)
	require.Equal(t, encode(event.Name, reviewPublic, event.Data), f.payload)
	require.Equal(t, maxConcurrentPolicyPublications, s.policyPublications)
}

func TestConfigMustFitLargestControlFrame(t *testing.T) {
	t.Parallel()
	cfg := Config{
		Apps:            []App{{ID: reviewApp, Key: reviewKey, Secret: reviewSecret}},
		MaxEventBytes:   128,
		MaxQueuedBytes:  256,
		ActivityTimeout: 100 * time.Second,
	}
	_, err := New(cfg)
	require.ErrorIs(t, err, ErrInvalid)

	cfg.MaxQueuedBytes = maxControlFrameSize(cfg.ActivityTimeout) - 1
	_, err = New(cfg)
	require.ErrorIs(t, err, ErrInvalid)

	cfg.MaxQueuedBytes++
	server, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, server.Shutdown(t.Context()))
}

func TestControlFramesFitSmallestQueue(t *testing.T) {
	t.Parallel()
	s, err := New(Config{
		Apps:               []App{{ID: reviewApp, Key: reviewKey, Secret: reviewSecret}},
		AllowMissingOrigin: true,
		MaxEventBytes:      128,
		MaxQueuedBytes:     maxControlFrameSize(defaultActivity),
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.NoError(t, s.Shutdown(ctx))
	})
	endpoint := httptest.NewServer(s)
	t.Cleanup(endpoint.Close)
	url := "ws" + strings.TrimPrefix(endpoint.URL, "http") + "/app/" + reviewKey
	client, response, err := ws.DefaultDialer.DialContext(t.Context(), url, nil)
	if response != nil {
		require.NoError(t, response.Body.Close())
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.SetReadDeadline(time.Now().Add(3*time.Second)))

	read := func() wireFrame {
		t.Helper()
		var msg wireFrame
		require.NoError(t, client.ReadJSON(&msg))
		return msg
	}
	require.Equal(t, "pusher:connection_established", read().Event)

	longestPublic := strings.Repeat("x", maxNameBytes)
	longestPrivate := privatePrefix + strings.Repeat("x", maxNameBytes-len(privatePrefix))
	for _, tc := range []struct {
		channel, responseEvent, responseChannel string
	}{
		{reviewPublic, eventSubscribed, reviewPublic},
		{longestPublic, eventSubscribed, longestPublic},
		{strings.Repeat("x", 2*maxNameBytes), eventError, ""},
		{longestPrivate, eventError, longestPrivate},
	} {
		request := struct {
			Event string         `json:"event"`
			Data  channelCommand `json:"data"`
		}{Event: testSubscribeEvent, Data: channelCommand{Channel: tc.channel}}
		require.NoError(t, client.WriteJSON(request))
		msg := read()
		require.Equal(t, tc.responseEvent, msg.Event)
		require.Equal(t, tc.responseChannel, msg.Channel)
	}

	require.NoError(t, s.Publish(t.Context(), reviewApp, []string{reviewPublic}, Event{Name: reviewEvent, Data: "{}"}, ""))
	require.Equal(t, wireFrame{Event: reviewEvent, Channel: reviewPublic, Data: "{}"}, read())
}
