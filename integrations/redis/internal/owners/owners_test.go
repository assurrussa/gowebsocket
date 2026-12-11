package owners_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/assurrussa/gowebsocket/integrations/redis/internal/owners"
	"github.com/assurrussa/gowebsocket/integrations/redis/internal/testredis"
)

func TestControlRequestAwaitsCurrentSocketOwner(t *testing.T) {
	c1, c2 := testredis.Open(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	a, err := owners.New(c1, "owners-test")
	if err != nil {
		t.Fatal(err)
	}
	b, err := owners.New(c2, "owners-test")
	if err != nil {
		t.Fatal(err)
	}
	sub := c2.Subscribe(ctx, b.Topic("node-b"))
	defer func() { _ = sub.Close() }()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	req := owners.Request{ID: "receipt-1", App: "tenant", Socket: "123.456", Body: json.RawMessage(`{"channel":"private-room"}`)}
	if err := b.Claim(ctx, req.App, req.Socket, "node-b", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := a.Claim(ctx, req.App, req.Socket, "node-a", 2*time.Second); !errors.Is(err, owners.ErrOwned) {
		t.Fatalf("second node could take ownership: %v", err)
	}
	if owner, err := a.Send(ctx, req, 2*time.Second); owner != "node-b" || err != nil {
		t.Fatalf("owner %q (%v)", owner, err)
	}
	message, err := sub.ReceiveMessage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var onB owners.Request
	if err := json.Unmarshal([]byte(message.Payload), &onB); err != nil || onB.ID != req.ID || onB.Socket != req.Socket {
		t.Fatalf("remote request: %+v %v", onB, err)
	}
	if ok, err := a.Finish(ctx, req, "node-a", true); ok || err != nil {
		t.Fatalf("wrong node accepted: %v %v", ok, err)
	}
	if ready, _, err := a.Result(ctx, req); ready || err != nil {
		t.Fatalf("ready before owner ack: %v %v", ready, err)
	}
	if ok, err := b.Finish(ctx, onB, "node-b", true); !ok || err != nil {
		t.Fatalf("owner result not recorded: %v %v", ok, err)
	}
	altered := req
	altered.Body = json.RawMessage(`{"channel":"private-another-room"}`)
	if ready, _, err := a.Result(ctx, altered); ready || err != nil {
		t.Fatalf("unrelated payload inherited a bound request's success: %v %v", ready, err)
	}
	if ready, accepted, err := a.Result(ctx, req); !ready || !accepted || err != nil {
		t.Fatalf("result = %v/%v %v", ready, accepted, err)
	}
}
