package pusher

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxPresenceMembers  = 100
	maxPresenceInfo     = 1024
	maxPresenceIDLength = 128
)

// A failed initial authorization can be retried with a fresh grant on a new
// connection. This is distinct from revocation of an established subscription.
var errRetrySubscription = fmt.Errorf("%w: retry initial subscription", ErrUnavailable)

type presenceData struct {
	UserID   json.RawMessage `json:"user_id"`   //nolint:tagliatelle // Pusher wire name.
	UserInfo json.RawMessage `json:"user_info"` //nolint:tagliatelle // Pusher wire name.
}

func presence(raw string) (string, map[string]any, error) {
	var member presenceData
	if json.Unmarshal([]byte(raw), &member) != nil {
		return "", nil, ErrInvalid
	}
	var userID string
	if json.Unmarshal(member.UserID, &userID) != nil {
		var number json.Number
		if err := json.Unmarshal(member.UserID, &number); err != nil {
			return "", nil, ErrInvalid
		}
		userID = string(number)
		for _, digit := range strings.TrimPrefix(userID, "-") {
			if digit < '0' || digit > '9' {
				return "", nil, ErrInvalid
			}
		}
	}
	if userID == "" || utf8.RuneCountInString(userID) > maxPresenceIDLength || len(member.UserInfo) > maxPresenceInfo {
		return "", nil, ErrInvalid
	}
	var info map[string]any
	if len(member.UserInfo) > 0 && json.Unmarshal(member.UserInfo, &info) != nil {
		return "", nil, ErrInvalid
	}
	return userID, info, nil
}

func stringsPresence(name string) bool { return strings.HasPrefix(name, presencePrefix) }

func isRestricted(name string) bool {
	return strings.HasPrefix(name, privatePrefix) || strings.HasPrefix(name, presencePrefix)
}

func (s *Server) subscribe(ctx context.Context, c *socket, params channelCommand) error {
	if !verifySubscription(c.app.settings, c.id, params) {
		return ErrInvalid
	}
	sub := &subscription{socket: c, name: params.Channel}
	if strings.HasPrefix(params.Channel, presencePrefix) {
		id, info, err := presence(params.ChannelData)
		if err != nil {
			return err
		}
		sub.userID, sub.info = id, info
	}

	s.mu.Lock()
	if s.closed || c.closed {
		s.mu.Unlock()
		return ErrUnavailable
	}
	if existing := c.subs[sub.name]; existing != nil {
		err := s.duplicate(existing, sub.userID)
		s.mu.Unlock()
		return err
	}
	if len(c.subs) >= s.cfg.MaxChannelsPerConnection {
		s.mu.Unlock()
		return ErrUnavailable
	}
	if !c.app.settings.Protected || !isRestricted(sub.name) {
		err := s.join(sub)
		s.mu.Unlock()
		return err
	}
	reg, registered := c.bindings[sub.name]
	if !registered || !time.Now().Before(reg.expiry) || reg.binding.PresenceUserID != sub.userID {
		s.mu.Unlock()
		return ErrInvalid
	}
	sub.binding = reg.binding
	sub.minGeneration = max(reg.binding.Generation, c.app.generationFloor(reg.binding))
	if c.app.pendingGrants == nil {
		c.app.pendingGrants = make(map[*subscription]struct{})
	}
	c.app.pendingGrants[sub] = struct{}{}
	s.mu.Unlock()

	start, decisions, err := s.authorize(ctx, c.app, []AccessRequest{sub.request(nil)})
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(c.app.pendingGrants, sub)
	// A matching invalidation or replacement registration fences this
	// response. Notifications for other principals leave it valid.
	if err != nil || s.closed || c.closed || sub.version != 0 ||
		c.bindings[sub.name] != reg || !time.Now().Before(reg.expiry) {
		return errRetrySubscription
	}
	decision := decisions[0]
	if decision.Unavailable || decision.Generation < sub.minGeneration {
		return errRetrySubscription
	}
	if !decision.Allowed {
		return ErrInvalid
	}
	if !s.validChannelGrant(decision, sub.minGeneration, start) {
		return errRetrySubscription
	}
	delete(c.bindings, sub.name)
	s.setGrant(sub, start, decision)
	return s.join(sub)
}

func (s *Server) duplicate(sub *subscription, userID string) error {
	if sub.userID != userID || !sub.canDeliver(time.Now()) {
		return ErrUnavailable
	}
	return s.ack(sub, false)
}

func (s *Server) join(sub *subscription) error {
	app := sub.socket.app
	topic := app.channels[sub.name]
	if topic == nil {
		topic = &channel{
			subscriptions: make(map[*socket]*subscription), members: make(map[string]*presenceMember),
		}
	}
	sub.topic = topic
	newMember := sub.userID != "" && topic.members[sub.userID] == nil
	if newMember && len(topic.members) >= maxPresenceMembers {
		return ErrInvalid
	}
	if err := s.ack(sub, true); err != nil {
		return err
	}
	app.channels[sub.name] = topic
	topic.subscriptions[sub.socket] = sub
	sub.socket.subs[sub.name] = sub
	app.index(sub, true)
	if newMember {
		topic.members[sub.userID] = &presenceMember{info: sub.info}
	}
	if sub.userID != "" {
		topic.members[sub.userID].count++
	}
	if newMember {
		data := map[string]any{"user_id": sub.userID, "user_info": sub.info}
		s.presenceUpdate(sub, "pusher_internal:member_added", data)
	}
	return nil
}

func (s *Server) ack(sub *subscription, required bool) error {
	data := map[string]any{}
	if sub.userID != "" {
		now := time.Now()
		info := sub.info
		if member := sub.topic.members[sub.userID]; member != nil {
			info = member.info
		}
		hash := map[string]any{sub.userID: info}
		// Expire roster entries at read time while the sweeper delivers
		// departure notifications to existing observers.
		for _, member := range sub.topic.subscriptions {
			if member.canDeliver(now) || member.paused && now.Before(member.deadline) {
				hash[member.userID] = sub.topic.members[member.userID].info
			}
		}
		ids := make([]string, 0, len(hash))
		for id := range hash {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		data["presence"] = map[string]any{"ids": ids, "hash": hash, "count": len(ids)}
	}
	payload := encodeJSON(eventSubscribed, sub.name, data)
	// A duplicate subscribe has already been acknowledged. It can skip a
	// redundant confirmation rather than evict a live subscription.
	if !required && (s.subscriptionQueueFull(sub, len(payload)) || s.socketQueueFull(sub.socket, len(payload))) {
		return nil
	}
	if len(payload) == 0 || len(payload) > s.cfg.MaxQueuedBytes {
		return ErrInvalid
	}
	s.enqueue(sub.socket, frame{payload: payload, sub: sub, disclose: true})
	if sub.overflow {
		return errRetrySubscription
	}
	return nil
}

func (s *Server) remove(sub *subscription) {
	if sub.closed {
		return
	}
	sub.closed = true
	c, topic := sub.socket, sub.topic
	delete(c.subs, sub.name)
	delete(c.bindings, sub.name)
	delete(topic.subscriptions, c)
	c.app.index(sub, false)
	c.dropSubscriptionFrames(sub)
	notify(c.wake)
	if len(topic.subscriptions) == 0 {
		delete(c.app.channels, sub.name)
		return
	}
	if sub.userID != "" {
		member := topic.members[sub.userID]
		member.count--
		if member.count == 0 {
			delete(topic.members, sub.userID)
			s.presenceUpdate(sub, "pusher_internal:member_removed", map[string]any{"user_id": sub.userID})
		}
	}
}

func (s *Server) presenceUpdate(sub *subscription, event string, data map[string]any) {
	payload := encodeJSON(event, sub.name, data)
	for conn, recipient := range sub.topic.subscriptions {
		if conn != sub.socket {
			s.enqueue(conn, frame{payload: payload, sub: recipient, disclose: true})
		}
	}
}

func (s *Server) enqueue(c *socket, f frame) {
	if c.closed || len(f.payload) == 0 || (f.sub != nil && (f.sub.closed || f.sub.overflow)) {
		return
	}
	size := len(f.payload)
	if s.subscriptionQueueFull(f.sub, size) || s.socketQueueFull(c, size) {
		now := time.Now()
		c.purgeFrames(func(queued frame) bool { return queued.sub != nil && queued.stale(now) })
	}
	if s.subscriptionQueueFull(f.sub, size) {
		c.overflowSubscription(f.sub)
		return
	}
	// A paused subscription can keep its frames until it runs out of space.
	// Those frames must not force an otherwise healthy channel to overflow.
	if f.sub == nil || !f.sub.paused {
		for s.socketQueueFull(c, size) {
			paused := c.queuedPausedSubscription()
			if paused == nil {
				break
			}
			c.overflowSubscription(paused)
		}
	}
	if s.socketQueueFull(c, size) {
		if f.sub != nil {
			c.overflowSubscription(f.sub)
		} else {
			c.stop()
		}
		return
	}
	if f.sub != nil {
		f.sub.queuedMessages++
		f.sub.queuedBytes += size
	}
	c.queue = append(c.queue, f)
	c.bytes += size
	c.app.queue.added(size)
	notify(c.wake)
}

func (s *Server) subscriptionQueueFull(sub *subscription, size int) bool {
	return sub != nil && (sub.queuedMessages >= s.cfg.MaxQueuedMessages ||
		size > s.cfg.MaxQueuedBytes-sub.queuedBytes)
}

func (s *Server) socketQueueFull(c *socket, size int) bool {
	return len(c.queue) >= s.cfg.MaxQueuedMessages || size > s.cfg.MaxQueuedBytes-c.bytes
}

func (c *socket) queuedPausedSubscription() *subscription {
	for _, f := range c.queue {
		if f.sub != nil && f.sub.paused {
			return f.sub
		}
	}
	return nil
}

func (c *socket) overflowSubscription(sub *subscription) {
	sub.overflow = true
	c.dropSubscriptionFrames(sub)
	notify(c.app.maintenance)
}

func (c *socket) dropSubscriptionFrames(sub *subscription) {
	c.purgeFrames(func(f frame) bool { return f.sub == sub })
}

func (c *socket) purgeFrames(drop func(frame) bool) {
	kept := c.queue[:0]
	for _, f := range c.queue {
		if drop(f) {
			c.releaseFrame(f)
		} else {
			kept = append(kept, f)
		}
	}
	clear(c.queue[len(kept):])
	c.queue = kept
}

func (s *Server) takeFrame(c *socket) (frame, time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for i := 0; i < len(c.queue); {
		f := c.queue[i]
		switch {
		case f.sub == nil:
			return c.dequeue(i), time.Time{}, true
		case f.stale(now):
			c.dequeue(i)
		case f.sub.paused:
			i++
		default:
			deadline := deadlineBefore(f.sub.deadline, f.eventUntil)
			return c.dequeue(i), deadline, true
		}
	}
	return frame{}, time.Time{}, false
}

func (c *socket) dequeue(i int) frame {
	f := c.queue[i]
	copy(c.queue[i:], c.queue[i+1:])
	c.queue[len(c.queue)-1] = frame{}
	c.queue = c.queue[:len(c.queue)-1]
	c.releaseFrame(f)
	if len(c.queue) != 0 {
		notify(c.wake)
	}
	return f
}

func (c *socket) releaseFrame(f frame) {
	size := len(f.payload)
	c.bytes -= size
	c.app.queue.removed(1, size)
	if f.sub != nil {
		f.sub.queuedBytes -= size
		f.sub.queuedMessages--
	}
}

func (f frame) stale(now time.Time) bool {
	return f.sub.closed || f.sub.overflow || (f.business && f.sub.checkEvent && f.eventUntil.IsZero()) ||
		(!f.sub.deadline.IsZero() && !now.Before(f.sub.deadline)) ||
		(!f.eventUntil.IsZero() && (!now.Before(f.eventUntil) || f.sub.version != f.eventVersion))
}

func (s *Server) canWrite(f frame) bool {
	if f.sub == nil || !f.disclose {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	return !f.stale(now) && f.sub.canDeliver(now)
}

func (sub *subscription) canDeliver(now time.Time) bool {
	return !sub.closed && !sub.overflow && !sub.paused && (sub.deadline.IsZero() || now.Before(sub.deadline))
}

func deadlineBefore(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}
