package pusher

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"time"
)

type presenceData struct {
	UserID   json.RawMessage `json:"user_id"`   //nolint:tagliatelle // Pusher wire name.
	UserInfo map[string]any  `json:"user_info"` //nolint:tagliatelle // Pusher wire name.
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
	if userID == "" || len(userID) > maxNameBytes {
		return "", nil, ErrInvalid
	}
	return userID, member.UserInfo, nil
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
		s.join(sub)
		s.mu.Unlock()
		return nil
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
	if err != nil || s.closed || c.closed || sub.version != 0 || c.bindings[sub.name] != reg ||
		!s.validChannelGrant(decisions[0], sub.minGeneration, start) {
		return ErrUnavailable
	}
	delete(c.bindings, sub.name)
	s.setGrant(sub, start, decisions[0])
	s.join(sub)
	return nil
}

func (s *Server) duplicate(sub *subscription, userID string) error {
	if sub.userID != userID || !sub.canDeliver(time.Now()) {
		return ErrUnavailable
	}
	s.ack(sub)
	return nil
}

func (s *Server) join(sub *subscription) {
	app := sub.socket.app
	topic := app.channels[sub.name]
	if topic == nil {
		topic = &channel{
			subscriptions: make(map[*socket]*subscription), members: make(map[string]*presenceMember),
		}
		app.channels[sub.name] = topic
	}
	sub.topic = topic
	topic.subscriptions[sub.socket] = sub
	sub.socket.subs[sub.name] = sub
	app.index(sub, true)
	newMember := sub.userID != "" && topic.members[sub.userID] == nil
	if newMember {
		topic.members[sub.userID] = &presenceMember{info: sub.info}
	}
	if sub.userID != "" {
		topic.members[sub.userID].count++
	}
	s.ack(sub)
	if newMember {
		data := map[string]any{"user_id": sub.userID, "user_info": sub.info}
		s.presenceUpdate(sub, "pusher_internal:member_added", data)
	}
}

func (s *Server) ack(sub *subscription) {
	data := map[string]any{}
	if sub.userID != "" {
		ids := make([]string, 0, len(sub.topic.members))
		hash := make(map[string]any, len(sub.topic.members))
		// The maintenance worker sweeps on a timer. Exclude expired entries
		// from a fresh roster even when its next sweep has not run.
		for _, member := range sub.topic.subscriptions {
			if member.canDeliver(time.Now()) || member.paused && time.Now().Before(member.deadline) {
				if _, exists := hash[member.userID]; !exists {
					ids = append(ids, member.userID)
					hash[member.userID] = sub.topic.members[member.userID].info
				}
			}
		}
		sort.Strings(ids)
		data["presence"] = map[string]any{"ids": ids, "hash": hash, "count": len(ids)}
	}
	s.enqueue(sub.socket, frame{
		payload: encodeJSON(eventSubscribed, sub.name, data), sub: sub, disclose: true,
	})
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
	if c.closed || len(f.payload) == 0 {
		return
	}
	size := len(f.payload)
	if f.sub != nil && (f.sub.queuedMessages >= s.cfg.MaxQueuedMessages ||
		f.sub.queuedBytes+size > s.cfg.MaxQueuedBytes) {
		f.sub.overflow = true
		notify(c.app.maintenance)
		return
	}
	if len(c.queue) >= s.cfg.MaxQueuedMessages || c.bytes+size > s.cfg.MaxQueuedBytes {
		if f.sub != nil {
			f.sub.overflow = true
			notify(c.app.maintenance)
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
	c.bytes -= len(f.payload)
	c.app.queue.removed(1, len(f.payload))
	if f.sub != nil {
		f.sub.queuedBytes -= len(f.payload)
		f.sub.queuedMessages--
	}
	if len(c.queue) != 0 {
		notify(c.wake)
	}
	return f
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
