package barrier_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/assurrussa/gowebsocket/integrations/redis/internal/barrier"
	"github.com/assurrussa/gowebsocket/integrations/redis/internal/testredis"
)

func TestRevocationRequiresBothNodesToAcknowledge(t *testing.T) {
	c1, c2 := testredis.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	a, err := barrier.New(ctx, c1, "isolated-control", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	b, err := barrier.New(ctx, c2, "isolated-control", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for node, cluster := range map[string]*barrier.Coordinator{"a": a, "b": b} {
		if err := cluster.Renew(ctx, node, time.Second, true); err != nil {
			t.Fatal(err)
		}
	}
	sub := c2.Subscribe(ctx, b.Topic())
	defer func() { _ = sub.Close() }()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	notice, err := a.Begin(ctx, barrier.Revocation{AppID: "tenant", Principal: "user", MinGeneration: 2}, 2*time.Second, "a")
	if err != nil {
		t.Fatal(err)
	}
	message, err := sub.ReceiveMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var onB barrier.Notice
	if err := json.Unmarshal([]byte(message.Payload), &onB); err != nil || onB != notice {
		t.Fatalf("remote notice %+v != %+v: %v", onB, notice, err)
	}
	if err := a.Ack(ctx, notice, "a"); err != nil {
		t.Fatal(err)
	}
	if err := a.Ack(ctx, notice, "non-member"); err != nil {
		t.Fatal(err)
	}
	if ready, err := a.Complete(ctx, notice); err != nil || ready {
		t.Fatalf("only one acknowledgment: %v %v", ready, err)
	}
	if err := b.Ack(ctx, onB, "b"); err != nil {
		t.Fatal(err)
	}
	if ready, err := a.Complete(ctx, notice); err != nil || !ready {
		t.Fatalf("both acknowledged: %v %v", ready, err)
	}
}

func TestStoppedWriterLeaseCannotRenewOrExpandDeadline(t *testing.T) {
	c1, _ := testredis.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	coord, err := barrier.New(ctx, c1, "isolated-lease", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := barrier.NewWriterLease(coord, "node-a", time.Second, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, ready := lease.Deadline(); ready {
		t.Fatal("writer is ready before Redis registers it")
	}
	before := time.Now()
	if err := lease.Renew(ctx); err != nil {
		t.Fatal(err)
	}
	if expires, ready := lease.Deadline(); !ready || expires.After(before.Add(time.Second)) {
		t.Fatalf("writer lease not conservatively fenced: %v %v", expires, ready)
	}
	lease.Stop()
	if _, ready := lease.Deadline(); ready {
		t.Fatal("writer remained active after stop")
	}
	if err := lease.Renew(ctx); !errors.Is(err, barrier.ErrExpired) {
		t.Fatalf("stopped renewal = %v", err)
	}
}

func TestTopologyResetFencesAnExistingEpoch(t *testing.T) {
	client, other := testredis.Open(t)
	const ns = "isolated-reset"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	old, err := barrier.New(ctx, client, ns, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	first, err := old.Allocate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Renew(ctx, "first", time.Second, true); err != nil {
		t.Fatal(err)
	}
	req := barrier.Revocation{AppID: "tenant", MinGeneration: 2}
	notice, err := old.Begin(ctx, req, 3*time.Second, "first")
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Ack(ctx, notice, "first"); err != nil {
		t.Fatal(err)
	}
	// Simulate the disappearance of coordination state, preserving the old
	// acknowledgment. Neither the still-existing receipt nor the old writer
	// lease can authorize success in an empty topology.
	if err := other.Del(ctx, "{"+ns+":control}:nodes").Err(); err != nil {
		t.Fatal(err)
	}
	if err := old.Renew(ctx, "first", time.Second, false); !errors.Is(err, barrier.ErrEpoch) {
		t.Fatalf("old renew = %v", err)
	}
	if ready, err := old.Complete(ctx, notice); ready || !errors.Is(err, barrier.ErrEpoch) {
		t.Fatalf("old receipt = %v, %v", ready, err)
	}
	if _, err := old.Begin(ctx, req, time.Second, "first"); !errors.Is(err, barrier.ErrEpoch) {
		t.Fatalf("old barrier = %v", err)
	}
	early, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if _, err := barrier.New(early, other, ns, time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("restart served early: %v", err)
	}
	fresh, err := barrier.New(ctx, other, ns, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	second, err := fresh.Allocate(ctx)
	if err != nil || first == second {
		t.Fatalf("boot id reused: %d %d %v", first, second, err)
	}
	if _, err := fresh.Begin(ctx, req, time.Second, "missing"); !errors.Is(err, barrier.ErrEpoch) {
		t.Fatalf("empty barrier = %v", err)
	}
	if err := old.Renew(ctx, "first", time.Second, true); !errors.Is(err, barrier.ErrEpoch) {
		t.Fatalf("old epoch reopened: %v", err)
	}
}
