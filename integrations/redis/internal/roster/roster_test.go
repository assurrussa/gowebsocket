package roster_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/assurrussa/gowebsocket/integrations/redis/internal/roster"
	"github.com/assurrussa/gowebsocket/integrations/redis/internal/testredis"
)

func TestPresenceRemainsWhileEitherNodeHoldsLease(t *testing.T) {
	a, b := fixture(t)
	ctx := t.Context()
	const app, channel = "tenant-a", "presence-chat"
	member := roster.Member{ID: "same-user", Info: json.RawMessage(`{"name":"first"}`)}
	defer func() {
		_, _ = a.Leave(context.Background(), app, channel, "node-a.1")
		_, _ = b.Leave(context.Background(), app, channel, "node-b.1")
	}()
	m, err := a.Join(ctx, app, channel, "node-a.1", member)
	requireMembers(t, m, err, "same-user")
	m, err = b.Join(ctx, app, channel, "node-b.1", roster.Member{ID: member.ID, Info: json.RawMessage(`{"name":"second"}`)})
	requireMembers(t, m, err, "same-user")
	if string(m[0].Info) != string(member.Info) {
		t.Fatalf("first tab's profile must remain canonical: %s", m[0].Info)
	}
	m, err = b.Snapshot(ctx, "tenant-b", channel)
	requireMembers(t, m, err)
	m, err = a.Leave(ctx, app, channel, "node-a.1")
	requireMembers(t, m, err, "same-user")
	m, err = b.Leave(ctx, app, channel, "node-b.1")
	requireMembers(t, m, err)
}

func TestOrphanedNodePresenceExpires(t *testing.T) {
	a, b := fixture(t)
	ctx := t.Context()
	const app, channel = "tenant-a", "presence-recovery"
	m, err := a.Join(ctx, app, channel, "dead-node.1", roster.Member{ID: "lost-user", Info: json.RawMessage(`{}`)})
	requireMembers(t, m, err, "lost-user")
	// Simulate an abruptly unavailable gateway by never calling Leave and
	// never renewing its socket lease. Read through a separate Redis client.
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for len(m) > 0 {
		select {
		case <-deadline.C:
			t.Fatal("orphaned presence did not expire")
		case <-tick.C:
			m, err = b.Snapshot(ctx, app, channel)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

func requireMembers(t *testing.T, members []roster.Member, err error, ids ...string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	actual := make([]string, 0, len(members))
	for _, member := range members {
		actual = append(actual, member.ID)
	}
	if !slices.Equal(actual, ids) {
		t.Fatalf("got %v, want %v", actual, ids)
	}
}

func fixture(t *testing.T) (a, b *roster.Store) {
	t.Helper()
	c1, c2 := testredis.Open(t)
	var err error
	a, err = roster.New(c1, strings.ToLower(t.Name()), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	b, err = roster.New(c2, strings.ToLower(t.Name()), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

func TestVersionedViewsAreTotallyOrderedAcrossPeers(t *testing.T) {
	a, b := fixture(t)
	ctx := t.Context()
	const app, channel = "tenant-a", "presence-version"
	member := roster.Member{ID: "only", Info: json.RawMessage(`{}`)}
	first, err := a.JoinView(ctx, app, channel, "node-a.1", member)
	requireMembers(t, first.Members, err, "only")
	second, err := b.JoinView(ctx, app, channel, "node-b.1", member)
	requireMembers(t, second.Members, err, "only")
	last, err := a.LeaveView(ctx, app, channel, "node-a.1")
	requireMembers(t, last.Members, err, "only")
	if first.Epoch == "" || first.Epoch != second.Epoch || second.Epoch != last.Epoch ||
		first.Revision >= second.Revision || second.Revision >= last.Revision {
		t.Fatalf("unordered views: %+v / %+v / %+v", first, second, last)
	}
}
