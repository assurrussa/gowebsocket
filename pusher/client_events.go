package pusher

import (
	"context"
	"encoding/json"
	"strings"
	"time"
)

const (
	clientEventPrefix = "client-"
	clientEventLimit  = 10 // Per reader per one-second window.
)

// Only active channel members may publish client events.
// The shared publication path applies normal recipient policy and queue limits.
func (c *socket) clientEvent(ctx context.Context, message command) {
	name := strings.TrimPrefix(message.Event, clientEventPrefix)
	if name == message.Event || name == "" ||
		!isRestricted(message.Channel) || encryptedChannel(message.Channel) || !validChannel(message.Channel) {
		return
	}
	now := time.Now()
	if !now.Before(c.clientWindow.Add(time.Second)) {
		c.clientWindow, c.clientCount = now, 0
	}
	if c.clientCount >= clientEventLimit {
		return
	}
	c.clientCount++

	var data string
	if len(message.Data) == 0 {
		return
	}
	if message.Data[0] == '"' {
		if json.Unmarshal(message.Data, &data) != nil || !json.Valid([]byte(data)) {
			return
		}
	} else {
		data = string(message.Data)
	}
	// Best effort: an ignored, rate-limited or overloaded whisper never
	// disconnects the source. It does not promise delivery or persistence.
	_ = c.server.publish(ctx, c.app.settings.ID, []string{message.Channel}, Event{Name: message.Event, Data: data}, c.id, false, c)
}
