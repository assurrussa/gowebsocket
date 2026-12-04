package pusher_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	ws "github.com/fasthttp/websocket"
	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher"
)

func TestProtectedPresencePreservesNewBindingAcrossRepeatedLeave(t *testing.T) {
	t.Parallel()
	s, addr := run(t, pusher.App{
		ID: appID, Key: appKey, Secret: appSecret, Protected: true,
		Authorize: func(_ context.Context, req []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
			out := make([]pusher.AccessDecision, len(req))
			for i := range out {
				out[i] = pusher.AccessDecision{Allowed: true, Generation: 1, TTL: time.Minute}
			}
			return out, nil
		},
	})
	b := dial(t, addr)
	id := strings.Repeat("я", 128)
	member, err := json.Marshal(map[string]string{"user_id": id})
	require.NoError(t, err)
	binding := pusher.Binding{
		AppID: appID, SocketID: b.id, Channel: presenceChannel, Principal: "principal",
		SessionRef: "presence-review-session", PresenceUserID: id, Generation: 1,
	}
	tooLong := binding
	tooLong.PresenceUserID += "я"
	require.ErrorIs(t, s.Register(tooLong), pusher.ErrInvalid)
	require.NoError(t, s.Register(binding))
	subscribe(t, b, presenceChannel, string(member))

	// The host may register the next join before the gateway sees the leave.
	require.NoError(t, s.Register(binding))
	for range 2 {
		require.NoError(t, b.WriteMessage(ws.TextMessage,
			[]byte(`{"event":"pusher:unsubscribe","data":{"channel":"`+presenceChannel+`"}}`)))
	}
	subscribe(t, b, presenceChannel, string(member))
}

func TestAppSigningCredentialsAreIsolated(t *testing.T) {
	t.Parallel()
	const otherApp = "other"
	app := pusher.App{ID: appID, Key: appKey, Secret: appSecret}
	for _, tc := range []struct {
		name string
		apps []pusher.App
	}{
		{"own public key", []pusher.App{{ID: appID, Key: appKey, Secret: appKey}}},
		{"shared signing secret", []pusher.App{app, {ID: otherApp, Key: "otherkey", Secret: appSecret}}},
		{"signing secret matches earlier key", []pusher.App{app, {ID: otherApp, Key: "otherkey", Secret: appKey}}},
		{"public key matches earlier signing secret", []pusher.App{
			app, {ID: otherApp, Key: appSecret, Secret: "othersecret"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := pusher.New(pusher.Config{Apps: tc.apps})
			require.ErrorIs(t, err, pusher.ErrInvalid)
		})
	}
}

func TestSocketProtocolVersion(t *testing.T) {
	t.Parallel()
	_, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	base := "ws" + strings.TrimPrefix(addr, "http") + "/app/" + appKey
	for _, tc := range []struct {
		name, query string
		supported   bool
	}{
		{"omitted", "", true},
		{"omitted with unrelated query", "?client=custom;value", true},
		{"current", "?protocol=7&client=js&version=8.6.0", true},
		{"older", "?protocol=6", false},
		{"newer", "?protocol=8", false},
		{"empty", "?protocol=", false},
		{"noncanonical", "?protocol=07", false},
		{"duplicate", "?protocol=7&protocol=7", false},
		{"duplicate encoded key", "?protocol=7&%70rotocol=7", false},
		{"invalid escape", "?protocol=%XX", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn, response, err := ws.DefaultDialer.DialContext(t.Context(), base+tc.query, nil)
			if response != nil {
				require.NoError(t, response.Body.Close())
			}
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			if tc.supported {
				require.Equal(t, "pusher:connection_established", read(t, conn).Event)
				return
			}
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
			_, _, err = conn.ReadMessage()
			require.True(t, ws.IsCloseError(err, 4007), "expected unsupported protocol close, got %v", err)
		})
	}
}

func TestSignedPublicationRequiresStringDataAndOneChannelField(t *testing.T) {
	t.Parallel()
	_, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	b := dial(t, addr)
	subscribe(t, b, "updates", "")
	now := time.Now().Unix()
	for _, fields := range []string{
		`"channel":"updates"`,
		`"channel":"updates","data":null`,
		`"channel":"updates","data":42`,
		`"channel":"updates","data":{}`,
		`"channel":"updates","channels":["updates"],"data":""`,
		`"channel":"updates","channels":null,"data":""`,
		`"channel":null,"channels":["updates"],"data":""`,
		`"channel":null,"data":""`,
		`"channels":null,"data":""`,
		`"channels":"updates","data":""`,
		`"data":""`,
	} {
		body := `{"name":"updated",` + fields + "}"
		require.Equal(t, http.StatusBadRequest, publishHTTP(t, addr, body, now, false), "%s", body)
	}
	body := `{"name":"blank","channel":"updates","data":""}`
	require.Equal(t, http.StatusOK, publishHTTP(t, addr, body, now, false))
	event := read(t, b.Conn)
	require.Equal(t, "blank", event.Event)
	require.Empty(t, event.Data)
}
