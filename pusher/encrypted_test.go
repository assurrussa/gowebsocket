package pusher_test

import (
	"encoding/base64"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher"
)

func TestEncryptedChannelRelaysOnlyCiphertext(t *testing.T) {
	t.Parallel()
	const (
		channel = "private-encrypted-chat.42"
		event   = "message-created"
	)
	s, addr := run(t, pusher.App{ID: appID, Key: appKey, Secret: appSecret})
	a, b := dial(t, addr), dial(t, addr)
	subscribe(t, a, channel, "")
	subscribe(t, b, channel, "")

	whisper(t, a, channel)
	content := pusher.Event{Name: event, Data: `{"message":"plaintext"}`}
	require.ErrorIs(t, s.Publish(t.Context(), appID, []string{channel}, content, ""), pusher.ErrInvalid)
	nonce := base64.StdEncoding.EncodeToString(make([]byte, 24))
	ciphertext := base64.StdEncoding.EncodeToString(make([]byte, 32))
	clean := `{"nonce":"` + nonce + `","ciphertext":"` + ciphertext + `"}`
	content.Data = clean
	require.ErrorIs(t, s.Publish(t.Context(), appID, []string{channel, "public"}, content, ""), pusher.ErrInvalid)

	body := `{"name":"` + event + `","channel":"` + channel +
		`","data":"{\"nonce\":\"` + nonce +
		`\",\"ciphertext\":\"` + ciphertext + `\",\"ignored\":\"plaintext\"}"}`
	require.Equal(t, http.StatusOK, publishHTTP(t, addr, body, time.Now().Unix(), false))
	for _, conn := range []browser{a, b} {
		got := read(t, conn.Conn)
		require.Equal(t, event, got.Event)
		require.Equal(t, channel, got.Channel)
		require.JSONEq(t, clean, got.Data)
		require.NotContains(t, got.Data, "plaintext")
	}
}
