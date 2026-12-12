package pusher_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher"
)

func TestEncryptedChannelCanonicalizesBase64ForPolicyAndEcho(t *testing.T) {
	t.Parallel()
	const channel = "private-encrypted-chat.7"
	observed := make(chan string, 1)
	s, addr := run(t, pusher.App{
		ID: appID, Key: appKey, Secret: appSecret, Protected: true,
		Authorize: func(ctx context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
			decisions := make([]pusher.AccessDecision, len(requests))
			for i, req := range requests {
				if req.Event != nil {
					select {
					case observed <- req.Event.Data:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				decisions[i] = pusher.AccessDecision{Allowed: true, CheckEvent: true, Generation: 1, TTL: time.Minute}
			}
			return decisions, nil
		},
	})
	peer := dial(t, addr)
	bind(t, s, peer, channel, annaSubject)
	nonce := base64.StdEncoding.EncodeToString([]byte("abcdefghijklmnopqrstuvwx"))
	ciphertext := base64.StdEncoding.EncodeToString([]byte("encrypted message"))
	wrapped, err := json.Marshal(map[string]string{
		"nonce": nonce[:8] + "\r\n" + nonce[8:], "ciphertext": ciphertext[:8] + "\n" + ciphertext[8:],
	})
	require.NoError(t, err)
	body, err := json.Marshal(struct {
		Name    string `json:"name"`
		Channel string `json:"channel"`
		Data    string `json:"data"`
	}{Name: "changed", Channel: channel, Data: string(wrapped)})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, publishHTTP(t, addr, string(body), time.Now().Unix(), false))
	got := read(t, peer.Conn)
	want := `{"nonce":"` + nonce + `","ciphertext":"` + ciphertext + `"}`
	require.JSONEq(t, want, got.Data)
	select {
	case data := <-observed:
		require.JSONEq(t, want, data)
	default:
		t.Fatal("no event policy check before delivery")
	}
}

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
	plaintext := `{"name":"` + event + `","channel":"` + channel + `","data":"{\"message\":\"plaintext\"}"}`
	require.Equal(t, http.StatusBadRequest, publishHTTP(t, addr, plaintext, time.Now().Unix(), false))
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
