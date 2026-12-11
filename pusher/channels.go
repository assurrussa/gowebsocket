package pusher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	presenceUserIDKey   = "user_id"
	presenceUserInfoKey = "user_info"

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

type parsedPresence struct {
	id      string
	info    map[string]any
	rawInfo json.RawMessage
}

func presence(raw string) (parsedPresence, error) {
	var member presenceData
	if json.Unmarshal([]byte(raw), &member) != nil {
		return parsedPresence{}, ErrInvalid
	}
	var userID string
	if json.Unmarshal(member.UserID, &userID) != nil {
		var number json.Number
		if err := json.Unmarshal(member.UserID, &number); err != nil {
			return parsedPresence{}, ErrInvalid
		}
		userID = string(number)
		for _, digit := range strings.TrimPrefix(userID, "-") {
			if digit < '0' || digit > '9' {
				return parsedPresence{}, ErrInvalid
			}
		}
	}
	if !validPresenceID(userID) || len(member.UserInfo) > maxPresenceInfo {
		return parsedPresence{}, ErrInvalid
	}
	var info map[string]any
	if len(member.UserInfo) > 0 && json.Unmarshal(member.UserInfo, &info) != nil {
		return parsedPresence{}, ErrInvalid
	}
	if len(member.UserInfo) == 0 {
		member.UserInfo = json.RawMessage("null")
	}
	var compact bytes.Buffer
	// Normalize after enforcing the original input budget. The stored and
	// relayed snapshots must compare equal even when the host sent whitespace.
	if err := json.Compact(&compact, member.UserInfo); err != nil {
		return parsedPresence{}, ErrInvalid
	}
	return parsedPresence{id: userID, info: info, rawInfo: compact.Bytes()}, nil
}

func validPresenceID(id string) bool {
	return id != "" && utf8.ValidString(id) && utf8.RuneCountInString(id) <= maxPresenceIDLength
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
		member, err := presence(params.ChannelData)
		if err != nil {
			return err
		}
		sub.userID, sub.info, sub.rawInfo = member.id, member.info, member.rawInfo
	}

	s.mu.Lock()
	if s.closed || c.closed {
		s.mu.Unlock()
		return ErrUnavailable
	}
	if c.retry {
		s.mu.Unlock()
		return errRetrySubscription
	}
	if existing := c.subs[sub.name]; existing != nil {
		if existing.userID != "" && existing.topic != nil {
			s.prunePresence(existing.topic, time.Now())
		}
		err := s.duplicate(existing, sub.userID)
		s.mu.Unlock()
		return err
	}
	if len(c.subs) >= s.cfg.MaxChannelsPerConnection {
		s.mu.Unlock()
		return ErrUnavailable
	}
	if !c.app.settings.Protected || !isRestricted(sub.name) {
		err := s.joinPresencePeer(ctx, sub, registration{})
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

	return s.authorizeSubscription(ctx, c, sub, reg)
}

func (s *Server) authorizeSubscription(ctx context.Context, c *socket, sub *subscription, reg registration) error {
	start, decisions, err := s.authorize(ctx, c.app, []AccessRequest{sub.request(nil)})
	s.mu.Lock()
	defer s.mu.Unlock()
	defer delete(c.app.pendingGrants, sub)
	// A matching invalidation or replacement registration fences this
	// response. Notifications for other principals leave it valid.
	if err != nil || s.closed || c.closed || c.retry || sub.version != 0 ||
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
	s.setGrant(sub, start, decision)
	if sub.userID == "" || s.presencePeer == nil {
		delete(c.bindings, sub.name)
		return s.join(sub)
	}
	err = s.joinPresencePeer(ctx, sub, reg)
	if err == nil {
		delete(c.bindings, sub.name)
	}
	return err
}

func (s *Server) duplicate(sub *subscription, userID string) error {
	if sub.userID != userID || !sub.canDeliver(time.Now()) {
		return ErrUnavailable
	}
	return s.ack(sub, false)
}

func (s *Server) join(sub *subscription) error {
	return s.joinWithPresenceView(sub, nil)
}

func (s *Server) joinWithPresenceView(sub *subscription, roster *peerPresenceView) error {
	app := sub.socket.app
	if topic := app.channels[sub.name]; sub.userID != "" && topic != nil {
		s.prunePresence(topic, time.Now())
	}
	topic := app.channels[sub.name]
	if topic == nil {
		topic = &channel{
			subscriptions: make(map[*socket]*subscription), members: make(map[string]*presenceMember),
		}
	}
	if roster != nil {
		s.applyPeerPresence(topic, sub.name, *roster)
	}
	sub.topic = topic
	newMember := sub.userID != "" && topic.members[sub.userID] == nil
	if newMember && len(topic.members) >= maxPresenceMembers {
		return errRetrySubscription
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
	if newMember && topic.peerRoster == nil {
		data := map[string]any{presenceUserIDKey: sub.userID, presenceUserInfoKey: sub.info}
		s.presenceUpdate(sub, "pusher_internal:member_added", data)
	}
	return nil
}

// Reconcile membership before both a roster snapshot and the first/last-tab
// decision. Expiry between maintenance ticks otherwise leaves those two views
// of the same user inconsistent.
func (s *Server) prunePresence(topic *channel, now time.Time) {
	// Delivering a departure may overflow a peer already visited by the
	// sweep. Recheck after removals before exposing the roster.
	for {
		before := len(topic.subscriptions)
		for _, member := range topic.subscriptions {
			if member.overflow || (!member.deadline.IsZero() && !now.Before(member.deadline)) {
				s.suspend(member)
			}
		}
		if len(topic.subscriptions) == before {
			return
		}
	}
}

func (s *Server) ack(sub *subscription, required bool) error {
	var payload []byte
	var info map[string]any
	if sub.userID != "" {
		info = sub.info
		if member := sub.topic.members[sub.userID]; member != nil {
			info = member.info
		}
		hash := map[string]any{sub.userID: info}
		if roster := sub.topic.peerRoster; roster != nil {
			for id, member := range roster.members {
				hash[id] = member
			}
		} else {
			for id, member := range sub.topic.members {
				hash[id] = member.info
			}
		}
		ids := make([]string, 0, len(hash))
		for id := range hash {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		payload = presenceAck(sub.name, ids, hash)
	} else {
		payload = encode(eventSubscribed, sub.name, "{}")
	}
	// A duplicate subscribe has already been acknowledged. It can skip a
	// redundant confirmation rather than evict a live subscription.
	if !required && (s.subscriptionQueueFull(sub, len(payload)) || s.socketQueueFull(sub.socket, len(payload))) {
		return nil
	}
	if len(payload) > s.cfg.MaxQueuedBytes && sub.userID != "" {
		own := presenceAck(sub.name, []string{sub.userID}, map[string]any{sub.userID: info})
		if len(own) > 0 && len(own) <= s.cfg.MaxQueuedBytes {
			return errRetrySubscription
		}
	}
	if len(payload) == 0 || len(payload) > s.cfg.MaxQueuedBytes {
		return ErrInvalid
	}
	if !s.queueFrame(sub.socket, frame{payload: payload, sub: sub}, false) {
		return errRetrySubscription
	}
	return nil
}

func presenceAck(name string, ids []string, members map[string]any) []byte {
	return encodeJSON(eventSubscribed, name, map[string]any{
		"presence": map[string]any{"ids": ids, "hash": members, "count": len(ids)},
	})
}

func (s *Server) remove(sub *subscription) {
	if sub.closed {
		return
	}
	sub.closed = true
	c := sub.socket
	delete(c.subs, sub.name)
	// An active subscription has already consumed its binding. Any new
	// registration here can belong to a later subscribe on the same socket.
	if !sub.writing {
		c.app.index(sub, false)
	}
	s.detach(sub)
}

func (s *Server) detach(sub *subscription) {
	c, topic := sub.socket, sub.topic
	if topic == nil {
		return
	}
	if topic.peerRoster != nil && s.presencePeer != nil {
		s.presencePeer.leave(sub.peerPresence())
	}
	delete(topic.subscriptions, c)
	c.dropSubscriptionFrames(sub)
	notify(c.wake)
	if len(topic.subscriptions) == 0 {
		delete(c.app.channels, sub.name)
	} else if sub.userID != "" {
		member := topic.members[sub.userID]
		member.count--
		if member.count == 0 {
			delete(topic.members, sub.userID)
			if topic.peerRoster == nil {
				s.presenceUpdate(sub, "pusher_internal:member_removed", map[string]any{presenceUserIDKey: sub.userID})
			}
		}
	}
	sub.topic = nil
}

func (s *Server) presenceUpdate(sub *subscription, event string, data map[string]any) {
	payload := encodeJSON(event, sub.name, data)
	for conn, recipient := range sub.topic.subscriptions {
		if conn != sub.socket {
			s.enqueue(conn, frame{payload: payload, sub: recipient})
		}
	}
}

func (s *Server) enqueue(c *socket, f frame) bool {
	return s.queueFrame(c, f, true)
}

// A failed subscribe acknowledgement is handled by the reader. An established
// socket that cannot accept ready frames must signal the loss to the client.
func (s *Server) queueFrame(c *socket, f frame, retryOnFull bool) bool {
	if c.closed || c.retry || len(f.payload) == 0 || (f.sub != nil && (f.sub.closed || f.sub.overflow)) {
		return false
	}
	size := len(f.payload)
	if s.socketQueueFull(c, size) {
		now := time.Now()
		c.purgeFrames(func(queued frame) bool { return queued.sub != nil && queued.stale(now) })
		if f.awaitingPolicy() && s.socketQueueFull(c, size) {
			// A frame without an event decision cannot evict a subscription.
			return false
		}
		if size <= s.cfg.MaxQueuedBytes && (f.sub == nil || !f.sub.paused) {
			s.makeRoom(c, f.sub, size)
		}
	}
	if s.socketQueueFull(c, size) {
		if f.sub != nil && f.sub.paused {
			c.overflowSubscription(f.sub)
		} else if retryOnFull {
			c.requestRetry()
		}
		return false
	}
	if f.sub != nil {
		f.sub.queuedMessages++
		f.sub.queuedBytes += size
	}
	c.queue = append(c.queue, f)
	c.bytes += size
	c.app.queue.added(size)
	notify(c.wake)
	return true
}

func (s *Server) subscriptionQueueFull(sub *subscription, size int) bool {
	return sub != nil && (sub.queuedMessages >= s.cfg.MaxQueuedMessages ||
		size > s.cfg.MaxQueuedBytes-sub.queuedBytes)
}

func (s *Server) socketQueueFull(c *socket, size int) bool {
	return len(c.queue) >= s.cfg.MaxQueuedMessages || size > s.cfg.MaxQueuedBytes-c.bytes
}

func (s *Server) makeRoom(c *socket, recipient *subscription, size int) {
	for s.socketQueueFull(c, size) {
		var same *subscription
		if s.subscriptionQueueFull(recipient, size) {
			same = recipient
		}
		if c.discardPendingFrame(same) {
			continue
		}
		if same != nil {
			return
		}
		paused := c.queuedPausedSubscription()
		if paused == nil {
			return
		}
		c.overflowSubscription(paused)
	}
}

func (c *socket) discardPendingFrame(only *subscription) bool {
	for i, f := range c.queue {
		if f.awaitingPolicy() && (only == nil || f.sub == only) {
			c.dequeue(i)
			return true
		}
	}
	return false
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

// A window describes the grant expiry used to configure the transport. It
// doesn't reserve queue space or grant permission to send.
type writeWindow struct {
	expiry   time.Time
	deadline time.Time
	retry    bool
}

func (s *Server) commitFrame(c *socket, prepared writeWindow) (frame, writeWindow, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.retry {
		return frame{}, writeWindow{retry: true}, false
	}
	now := time.Now()
	lease, ready := s.protectedWriterDeadline(c, now)
	if !ready {
		c.requestRetry()
		return frame{}, writeWindow{retry: true}, false
	}
	i := c.nextFrame(now)
	if i < 0 {
		return frame{}, writeWindow{}, false
	}
	f := c.queue[i]
	var expiry time.Time
	if f.sub != nil {
		expiry = deadlineBefore(f.sub.deadline, f.policyDeadline())
	}
	expiry = deadlineBefore(expiry, lease)
	// Re-select under the lock after SetWriteDeadline. A pause keeps its
	// frames queued; another eligible channel can use the configured deadline
	// if its grant has the same expiry.
	if !prepared.expiry.Equal(expiry) || !now.Before(prepared.deadline) {
		return frame{}, writeWindow{expiry: expiry, deadline: deadlineBefore(now.Add(writeTimeout), expiry)}, false
	}
	if f.sub != nil && f.sub.binding.Principal != "" {
		f.sub.writing = true
		f.sub.writeGeneration = f.sub.generation
	}
	return c.dequeue(i), prepared, true
}

func (s *Server) protectedWriterDeadline(c *socket, now time.Time) (time.Time, bool) {
	if !c.app.settings.Protected || s.writerLease == nil {
		return time.Time{}, true
	}
	until, ready := s.writerLease()
	return until, ready && now.Before(until)
}

func (c *socket) nextFrame(now time.Time) int {
	var blocked map[*subscription]bool
	for i := 0; i < len(c.queue); {
		f := c.queue[i]
		switch {
		case f.sub == nil:
			return i
		case f.stale(now):
			c.dequeue(i)
		case f.awaitingPolicy():
			if blocked == nil {
				blocked = make(map[*subscription]bool)
			}
			blocked[f.sub] = true
			i++
		case f.sub.paused || blocked[f.sub]:
			i++
		default:
			return i
		}
	}
	return -1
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
	if f.awaitingPolicy() {
		f.pending.discarded = true
	}
	size := len(f.payload)
	c.bytes -= size
	c.app.queue.removed(1, size)
	if f.sub != nil {
		f.sub.queuedBytes -= size
		f.sub.queuedMessages--
	}
}

func (f frame) stale(now time.Time) bool {
	return f.sub.closed || f.sub.overflow || (f.business && f.sub.checkEvent && f.pending == nil) ||
		(!f.sub.deadline.IsZero() && !now.Before(f.sub.deadline)) || f.policyStale(now)
}

func (s *Server) finishWrite(sub *subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub.writing = false
	if sub.writeDone != nil {
		close(sub.writeDone)
		sub.writeDone = nil
	}
	if sub.closed {
		sub.socket.app.index(sub, false)
	}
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
