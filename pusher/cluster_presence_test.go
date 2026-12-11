//nolint:testpackage // Exercise private roster transitions without Redis scheduling.
package pusher

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTwoGatewayPresenceUsesAuthoritativeUserRoster(t *testing.T) {
	t.Parallel()
	const channel = "presence-room"
	const shared = `{"user_id":"same","user_info":{"name":"Shared"}}`
	const other = `{"user_id":"different","user_info":{"name":"Other"}}`
	cfg := Config{Apps: []App{{ID: reviewApp, Key: reviewKey, Secret: reviewSecret}}, AllowMissingOrigin: true}
	a, aURL := startClusterProofGateway(t, cfg, nil)
	b, bURL := startClusterProofGateway(t, cfg, nil)
	fixture := &proofPresenceAuthority{nodes: []*Server{a, b}, registered: make(map[string]peerPresenceClaim)}
	a.presencePeer = fixture.hooks()
	b.presencePeer = fixture.hooks()
	left := connectClusterProofWithPresence(t, aURL, channel, shared)
	require.JSONEq(t, `{"presence":{"ids":["same"],"hash":{"same":{"name":"Shared"}},"count":1}}`, readClusterProof(t, left).Data)
	right := connectClusterProofWithPresence(t, bURL, channel, shared)
	require.JSONEq(t, `{"presence":{"ids":["same"],"hash":{"same":{"name":"Shared"}},"count":1}}`, readClusterProof(t, right).Data)
	third := connectClusterProofWithPresence(t, bURL, channel, other)
	require.JSONEq(t, `{"presence":{"ids":["different","same"],"hash":`+
		`{"different":{"name":"Other"},"same":{"name":"Shared"}},"count":2}}`,
		readClusterProof(t, third).Data)
	require.Equal(t, "pusher_internal:member_added", readClusterProof(t, left).Event)
	require.Equal(t, "pusher_internal:member_added", readClusterProof(t, right).Event)

	require.NoError(t, left.WriteJSON(command{Event: "pusher:unsubscribe", Data: json.RawMessage(`{"channel":"presence-room"}`)}))
	require.NoError(t, left.WriteJSON(command{Event: clusterTestPing}))
	require.Equal(t, "pusher:pong", readClusterProof(t, left).Event)
	fixture.flushLeaves()
	require.NoError(t, right.WriteJSON(command{Event: clusterTestPing}))
	require.Equal(t, "pusher:pong", readClusterProof(t, right).Event)
	require.NoError(t, right.WriteJSON(command{Event: "pusher:unsubscribe", Data: json.RawMessage(`{"channel":"presence-room"}`)}))
	require.NoError(t, right.WriteJSON(command{Event: clusterTestPing}))
	require.Equal(t, "pusher:pong", readClusterProof(t, right).Event)
	fixture.flushLeaves()
	departure := readClusterProof(t, third)
	require.Equal(t, "pusher_internal:member_removed", departure.Event)
	require.JSONEq(t, `{"user_id":"same"}`, departure.Data)
}

type proofPresenceAuthority struct {
	mu         sync.Mutex
	revision   uint64
	nodes      []*Server
	registered map[string]peerPresenceClaim
	leaving    []peerPresenceClaim
}

func (f *proofPresenceAuthority) hooks() *peerPresenceHooks {
	return &peerPresenceHooks{
		join: func(_ context.Context, claim peerPresenceClaim) (peerPresenceView, error) {
			f.mu.Lock()
			f.registered[claim.leaseID] = claim
			view := f.snapshot(claim.channel)
			f.mu.Unlock()
			f.publish(claim, view)
			return view, nil
		},
		leave: func(claim peerPresenceClaim) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.leaving = append(f.leaving, claim)
		},
	}
}

func (f *proofPresenceAuthority) snapshot(channel string) peerPresenceView {
	f.revision++
	view := peerPresenceView{epoch: "proof", revision: f.revision, members: make(map[string]json.RawMessage)}
	for _, claim := range f.registered {
		if claim.channel == channel {
			payload, err := json.Marshal(claim.info)
			if err != nil {
				panic(err)
			}
			view.members[claim.userID] = payload
		}
	}
	return view
}

func (f *proofPresenceAuthority) publish(claim peerPresenceClaim, view peerPresenceView) {
	for _, node := range f.nodes {
		_ = node.receivePeerPresence(claim.appID, claim.channel, view)
	}
}

func (f *proofPresenceAuthority) flushLeaves() {
	for {
		f.mu.Lock()
		if len(f.leaving) == 0 {
			f.mu.Unlock()
			return
		}
		claim := f.leaving[0]
		f.leaving = f.leaving[1:]
		delete(f.registered, claim.leaseID)
		view := f.snapshot(claim.channel)
		f.mu.Unlock()
		f.publish(claim, view)
	}
}
