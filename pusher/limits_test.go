//nolint:testpackage // The tests exercise queue admission with a fixed socket state.
package pusher

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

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

func TestConfigMustFitLargestConnectionGreeting(t *testing.T) {
	t.Parallel()
	cfg := Config{
		Apps:           []App{{ID: reviewApp, Key: reviewKey, Secret: reviewSecret}},
		MaxEventBytes:  32,
		MaxQueuedBytes: 96,
	}
	_, err := New(cfg)
	require.ErrorIs(t, err, ErrInvalid)

	// Crossing a decimal boundary enlarges the actual greeting frame.
	cfg.ActivityTimeout = 99 * time.Second
	cfg.MaxQueuedBytes = len(connectionEstablishedFrame(longestSocketID, cfg.ActivityTimeout))
	server, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, server.Shutdown(t.Context()))

	cfg.ActivityTimeout += time.Second
	_, err = New(cfg)
	require.ErrorIs(t, err, ErrInvalid)
}
