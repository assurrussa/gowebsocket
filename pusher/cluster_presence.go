package pusher

import (
	"bytes"
	"context"
	"encoding/json"
	"time"
)

type peerPresenceClaim struct {
	appID, channel, socketID, userID, leaseID string
	info                                      json.RawMessage
}

type peerPresenceView struct {
	epoch    string
	revision uint64
	members  map[string]json.RawMessage // Immutable once passed to the gateway.
}

type pendingPresenceView struct {
	joins int
	view  peerPresenceView
}

type peerPresenceHooks struct {
	join  func(context.Context, peerPresenceClaim) (peerPresenceView, error)
	leave func(peerPresenceClaim) // Must enqueue without network I/O.
}

func (sub *subscription) peerPresence() peerPresenceClaim {
	return peerPresenceClaim{
		appID: sub.socket.app.settings.ID, channel: sub.name,
		socketID: sub.socket.id, userID: sub.userID, leaseID: sub.peerLeaseID, info: sub.rawInfo,
	}
}

func (view peerPresenceView) valid() bool {
	if view.epoch == "" || view.revision == 0 || len(view.members) > maxPresenceMembers {
		return false
	}
	for id, info := range view.members {
		if !validPresenceID(id) || len(info) > maxPresenceInfo || !json.Valid(info) {
			return false
		}
	}
	return true
}

// joinPresencePeer is called with the local mutex held. It retains the
// pending grant in the local invalidation index across the network call and
// checks that grant again before acknowledging a distributed presence join.
func (s *Server) joinPresencePeer(ctx context.Context, sub *subscription, reg registration) (err error) {
	if sub.userID == "" || s.presencePeer == nil {
		return s.join(sub)
	}
	c, app := sub.socket, sub.socket.app
	identity, err := socketID()
	if err != nil {
		return errRetrySubscription
	}
	sub.peerLeaseID = c.id + ":" + identity
	if app.presenceJoining == nil {
		app.presenceJoining = make(map[string]*pendingPresenceView)
	}
	inFlight := app.presenceJoining[sub.name]
	if inFlight == nil {
		inFlight = new(pendingPresenceView)
		app.presenceJoining[sub.name] = inFlight
	}
	inFlight.joins++
	defer func() {
		inFlight.joins--
		if inFlight.joins == 0 {
			delete(app.presenceJoining, sub.name)
		}
	}()
	claim := sub.peerPresence()
	version := sub.version
	s.mu.Unlock()
	view, err := s.presencePeer.join(ctx, claim)
	s.mu.Lock()
	if err != nil {
		return errRetrySubscription
	}
	defer func() {
		if err != nil {
			s.presencePeer.leave(claim)
		}
	}()
	now := time.Now()
	if _, ready := s.protectedWriterDeadline(c, now); !ready {
		return errRetrySubscription
	}
	if s.closed || c.closed || c.retry || c.subs[sub.name] != nil || sub.version != version ||
		(!sub.deadline.IsZero() && !now.Before(sub.deadline)) ||
		(reg.binding.Principal != "" && (c.bindings[sub.name] != reg || !now.Before(reg.expiry))) {
		return errRetrySubscription
	}
	if inFlight.view.epoch == view.epoch && inFlight.view.revision > view.revision {
		view = inFlight.view
	}
	if topic := app.channels[sub.name]; topic != nil && topic.peerRoster != nil {
		if topic.peerRoster.epoch != view.epoch {
			return errRetrySubscription
		}
		if topic.peerRoster.revision > view.revision {
			view = *topic.peerRoster
		}
	}
	if !view.valid() || view.members[sub.userID] == nil {
		return errRetrySubscription
	}
	return s.joinWithPresenceView(sub, &view)
}

// receivePeerPresence is scoped to an existing topic or in-flight joins;
// arbitrary notices cannot retain channel snapshots in this server.
func (s *Server) receivePeerPresence(appID, name string, view peerPresenceView) error {
	if !stringsPresence(name) || !validChannel(name) || !view.valid() {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	app := s.byID[appID]
	if s.closed || app == nil || s.presencePeer == nil {
		return ErrUnavailable
	}
	pending := app.presenceJoining[name]
	if pending != nil && (pending.view.epoch != view.epoch || view.revision > pending.view.revision) {
		pending.view = view
	}
	if topic := app.channels[name]; topic != nil {
		s.applyPeerPresence(topic, name, view)
	}
	return nil
}

func (s *Server) applyPeerPresence(topic *channel, name string, view peerPresenceView) {
	previous := topic.peerRoster
	if previous != nil {
		if previous.epoch != view.epoch {
			for _, sub := range topic.subscriptions {
				sub.socket.requestRetry()
			}
			return
		}
		if previous.revision >= view.revision {
			return
		}
	}
	topic.peerRoster = &view
	for _, sub := range topic.subscriptions {
		if view.members[sub.userID] == nil {
			sub.socket.requestRetry()
		}
	}
	if previous == nil {
		return
	}
	for id, info := range previous.members {
		if !bytes.Equal(view.members[id], info) {
			s.peerPresenceEvent(topic, name, "pusher_internal:member_removed", map[string]any{presenceUserIDKey: id})
		}
	}
	for id, info := range view.members {
		if !bytes.Equal(previous.members[id], info) {
			s.peerPresenceEvent(topic, name, "pusher_internal:member_added", map[string]any{
				presenceUserIDKey: id, presenceUserInfoKey: info,
			})
		}
	}
}

func (s *Server) peerPresenceEvent(topic *channel, name, event string, payload map[string]any) {
	encoded := encodeJSON(event, name, payload)
	for conn, recipient := range topic.subscriptions {
		s.enqueue(conn, frame{payload: encoded, sub: recipient})
	}
}
