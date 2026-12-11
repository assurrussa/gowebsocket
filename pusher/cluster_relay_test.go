//nolint:testpackage // Install the private relay hooks to exercise both real sockets.
package pusher

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ws "github.com/fasthttp/websocket"
	"github.com/stretchr/testify/require"
)

const (
	clusterTestPing    = "pusher:ping"
	testSubscribeEvent = "pusher:subscribe"
)

func TestTwoGatewaysRelayPrivatePublicationAndWhisper(t *testing.T) {
	t.Parallel()
	const channelName = "private-room"
	out := make(chan peerPublication, 8)
	route := func(message peerPublication) { out <- message }
	cfg := Config{Apps: []App{{ID: reviewApp, Key: reviewKey, Secret: reviewSecret}}, AllowMissingOrigin: true}
	a, aURL := startClusterProofGateway(t, cfg, route)
	b, bURL := startClusterProofGateway(t, cfg, route)
	left := connectClusterProof(t, aURL, channelName)
	right := connectClusterProof(t, bURL, channelName)
	require.NoError(t, a.Publish(t.Context(), reviewApp, []string{channelName}, Event{Name: "hello", Data: `{}`}, ""))
	require.Equal(t, "hello", readClusterProof(t, left).Event)
	packet := nextClusterProofPacket(t, out)
	require.NoError(t, b.receivePeer(t.Context(), packet))
	require.Equal(t, "hello", readClusterProof(t, right).Event)
	require.Empty(t, out)

	require.NoError(t, left.WriteJSON(wireFrame{Event: "client-typing", Channel: channelName, Data: `{"typing":true}`}))
	packet = nextClusterProofPacket(t, out)
	require.NotEmpty(t, packet.exceptSocket)
	require.NoError(t, b.receivePeer(t.Context(), packet))
	inbound := readClusterProof(t, right)
	require.Equal(t, "client-typing", inbound.Event)
	require.JSONEq(t, `{"typing":true}`, inbound.Data)
	require.NoError(t, left.WriteJSON(wireFrame{Event: clusterTestPing}))
	require.Equal(t, "pusher:pong", readClusterProof(t, left).Event)
	require.Empty(t, out)
}

func startClusterProofGateway(t *testing.T, cfg Config, relay func(peerPublication)) (*Server, string) {
	t.Helper()
	s, err := New(cfg)
	require.NoError(t, err)
	if relay != nil {
		s.relay = func(p peerPublication) (func() error, error) { return func() error { relay(p); return nil }, nil }
	}
	http := httptest.NewServer(s)
	t.Cleanup(http.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		require.NoError(t, s.Shutdown(ctx))
	})
	return s, "ws" + strings.TrimPrefix(http.URL, "http") + "/app/" + reviewKey
}

func connectClusterProof(t *testing.T, location, channel string) *ws.Conn {
	t.Helper()
	return connectClusterProofWithPresence(t, location, channel, "")
}

func connectClusterProofWithPresence(t *testing.T, location, channel, member string) *ws.Conn {
	t.Helper()
	conn, response, err := ws.DefaultDialer.DialContext(t.Context(), location, nil)
	if response != nil {
		require.NoError(t, response.Body.Close())
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	var socket struct {
		ID string `json:"socket_id"` //nolint:tagliatelle // Pusher wire name.
	}
	handshake := readClusterProof(t, conn)
	require.Equal(t, "pusher:connection_established", handshake.Event)
	require.NoError(t, json.Unmarshal([]byte(handshake.Data), &socket))
	signed := socket.ID + ":" + channel
	if member != "" {
		signed += ":" + member
	}
	auth := reviewKey + ":" + string(sign(reviewSecret, signed))
	input, err := json.Marshal(channelCommand{Channel: channel, Auth: auth, ChannelData: member})
	require.NoError(t, err)
	require.NoError(t, conn.WriteJSON(command{Event: testSubscribeEvent, Data: input}))
	if member == "" {
		require.Equal(t, eventSubscribed, readClusterProof(t, conn).Event)
	}
	return conn
}

func readClusterProof(t *testing.T, conn *ws.Conn) wireFrame {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	var received wireFrame
	require.NoError(t, conn.ReadJSON(&received))
	return received
}

func nextClusterProofPacket(t *testing.T, relay chan peerPublication) peerPublication {
	t.Helper()
	select {
	case m := <-relay:
		return m
	case <-time.After(time.Second):
		t.Fatal("peer message did not arrive")
		return peerPublication{}
	}
}
