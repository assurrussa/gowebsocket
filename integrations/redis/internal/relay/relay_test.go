package relay_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/assurrussa/gowebsocket/integrations/redis/internal/relay"
	"github.com/assurrussa/gowebsocket/integrations/redis/internal/testredis"
)

func TestTwoNodesExchangeEventsAndSuppressLocalEcho(t *testing.T) {
	c1, c2 := testredis.Open(t)
	a, err := relay.New(c1, "isolated-relay-test", "node-a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := relay.New(c2, "isolated-relay-test", "node-b")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	one, err := a.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = one.Close() }()
	two, err := b.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = two.Close() }()
	e := relay.Event{
		AppID: "tenant", Channels: []string{"private-room"}, Name: "client-typing", Data: `{"typing":true}`,
		ExceptSocket: "246.123",
	}
	if err := a.Publish(ctx, e); err != nil {
		t.Fatal(err)
	}
	got, err := two.Receive(ctx)
	if err != nil || !reflect.DeepEqual(got, e) {
		t.Fatalf("second node got %+v, want %+v (error %v)", got, e, err)
	}
	reply := relay.Event{AppID: "tenant", Channels: []string{"private-room"}, Name: "reply", Data: "{}"}
	if err := b.Publish(ctx, reply); err != nil {
		t.Fatal(err)
	}
	got, err = one.Receive(ctx)
	if err != nil || !reflect.DeepEqual(got, reply) {
		t.Fatalf("first node got %+v, want %+v (error %v)", got, reply, err)
	}
}
