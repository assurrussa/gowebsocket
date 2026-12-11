// Package relay transports bounded, best-effort gateway events between peers.
// Neither the socket nor its authorization lease ever moves to another node.
package relay

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redis/go-redis/v9"
)

const maxPacket = 1 << 20

var ErrInvalid = errors.New("cluster relay: invalid input")

type Event struct {
	AppID          string   `json:"appId"`
	Channels       []string `json:"channels"`
	Name           string   `json:"name"`
	Data           string   `json:"data"`
	ExceptSocket   string   `json:"exceptSocket"`
	PresenceSender string   `json:"presenceSender,omitempty"`
}

type packet struct {
	Node  string `json:"node"`
	Event Event  `json:"event"`
}

type Relay struct {
	client *redis.Client
	node   string
	topic  string
}

func New(client *redis.Client, namespace, node string) (*Relay, error) {
	if client == nil || !validIdentifier(namespace, 64) || !validIdentifier(node, 128) {
		return nil, ErrInvalid
	}
	return &Relay{client: client, node: node, topic: namespace + ":event"}, nil
}

func validIdentifier(value string, maxLength int) bool {
	return value != "" && len(value) <= maxLength && !strings.ContainsAny(value, ":{}\r\n\x00")
}

func valid(event Event) bool {
	return validIdentifier(event.AppID, 128) && len(event.Channels) > 0 && len(event.Channels) <= 100 &&
		event.Name != "" && len(event.Name) <= 200 && len(event.Data) <= maxPacket &&
		len(event.ExceptSocket) <= 40
}

func (r *Relay) Encode(event Event) ([]byte, error) {
	if !valid(event) {
		return nil, ErrInvalid
	}
	data, err := json.Marshal(packet{Node: r.node, Event: event})
	if err != nil {
		return nil, err
	}
	if len(data) > maxPacket {
		return nil, ErrInvalid
	}
	return data, nil
}

func (r *Relay) Send(ctx context.Context, data []byte) error {
	return r.client.Publish(ctx, r.topic, data).Err()
}

func (r *Relay) Publish(ctx context.Context, event Event) error {
	data, err := r.Encode(event)
	if err != nil {
		return err
	}
	return r.Send(ctx, data)
}

type Inbox struct {
	node string
	conn *redis.PubSub
}

// Open waits for the SUBSCRIBE acknowledgement. The caller owns Close and
// may mark a gateway ready only once Open returns successfully.
func (r *Relay) Open(ctx context.Context) (*Inbox, error) {
	conn := r.client.Subscribe(ctx, r.topic)
	msg, err := conn.Receive(ctx)
	if err == nil {
		ack, ok := msg.(*redis.Subscription)
		if !ok || ack.Kind != "subscribe" || ack.Channel != r.topic {
			err = ErrInvalid
		}
	}
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &Inbox{node: r.node, conn: conn}, nil
}

// Receive reads from this subscription without a reconnect/replay contract.
// A transport error or unexpected subscription response is terminal for the
// current inbox. A new gateway connection can then establish fresh grants.
func (i *Inbox) Receive(ctx context.Context) (Event, error) {
	for {
		raw, err := i.conn.Receive(ctx)
		if err != nil {
			return Event{}, err
		}
		msg, ok := raw.(*redis.Message)
		if !ok {
			return Event{}, ErrInvalid
		}
		if len(msg.Payload) > maxPacket {
			continue
		}
		var input packet
		if json.Unmarshal([]byte(msg.Payload), &input) != nil || input.Node == i.node ||
			!validIdentifier(input.Node, 128) || !valid(input.Event) {
			continue
		}
		return input.Event, nil
	}
}

func (i *Inbox) Close() error { return i.conn.Close() }
