package pusher

import (
	"context"
	"time"

	"github.com/assurrussa/gowebsocket/internal/safety"
)

const maxGenerationFloors = 10000

// Register binds a protected channel to a verified host identity. Only trusted
// callers may use this API. The binding alone does not enter the channel.
func (s *Server) Register(binding Binding) error {
	if !isRestricted(binding.Channel) || !validChannel(binding.Channel) || binding.Principal == "" ||
		binding.SessionRef == "" || len(binding.Principal) > 512 || len(binding.SessionRef) > 512 ||
		len(binding.PresenceUserID) > maxNameBytes ||
		(stringsPresence(binding.Channel) != (binding.PresenceUserID != "")) {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	app := s.byID[binding.AppID]
	if s.closed || app == nil || !app.settings.Protected {
		return ErrUnavailable
	}
	c := app.sockets[binding.SocketID]
	if c == nil || c.closed {
		return ErrUnknownSocket
	}
	if binding.Generation < app.generationFloor(binding) {
		return ErrUnavailable
	}
	if c.principal != "" && (c.principal != binding.Principal || c.sessionRef != binding.SessionRef) {
		return ErrInvalid
	}
	if prior, exists := c.bindings[binding.Channel]; exists {
		if binding.Generation < prior.binding.Generation || binding.PresenceUserID != prior.binding.PresenceUserID {
			return ErrInvalid
		}
	} else if len(c.bindings) >= s.cfg.MaxChannelsPerConnection {
		return ErrUnavailable
	}
	if sub := c.subs[binding.Channel]; sub != nil && binding.PresenceUserID != sub.userID {
		return ErrInvalid
	}
	c.principal, c.sessionRef = binding.Principal, binding.SessionRef
	c.bindings[binding.Channel] = registration{binding: binding, expiry: time.Now().Add(bindingTTL)}
	return nil
}

// Invalidate pauses affected protected subscriptions. The writer checks the
// updated state even for queued frames, and renewal revalidates with the host.
func (s *Server) Invalidate(message Invalidation) error {
	if message.Principal != "" && message.SessionRef != "" {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	app := s.byID[message.AppID]
	if s.closed || app == nil || !app.settings.Protected {
		return ErrUnavailable
	}
	if !app.advanceFloor(message) {
		return nil
	}
	all := message.Principal == "" && message.SessionRef == ""
	if len(app.principalFloors)+len(app.sessionFloors) > maxGenerationFloors {
		for _, floors := range []map[string]uint64{app.principalFloors, app.sessionFloors} {
			for _, floor := range floors {
				app.floor = max(app.floor, floor)
			}
			clear(floors)
		}
		all = true
	}
	app.fencePending(message, all)
	now := time.Now()
	switch {
	case all:
		for _, sockets := range app.principals {
			for sub := range sockets {
				app.pause(sub, now, message.MinGeneration)
			}
		}
	case message.Principal != "":
		for sub := range app.principals[message.Principal] {
			app.pause(sub, now, message.MinGeneration)
		}
	default:
		for sub := range app.sessionRefs[message.SessionRef] {
			app.pause(sub, now, message.MinGeneration)
		}
	}
	notify(app.wake)
	return nil
}

func (a *application) fencePending(message Invalidation, all bool) {
	for sub := range a.pendingGrants {
		matches := all || message.Principal != "" && sub.binding.Principal == message.Principal ||
			message.SessionRef != "" && sub.binding.SessionRef == message.SessionRef
		if matches && (message.MinGeneration == 0 || sub.minGeneration < a.generationFloor(sub.binding)) {
			sub.version++
		}
	}
}

func (a *application) advanceFloor(msg Invalidation) bool {
	if msg.MinGeneration == 0 {
		return true
	}
	switch {
	case msg.Principal != "":
		if msg.MinGeneration <= max(a.floor, a.principalFloors[msg.Principal]) {
			return false
		}
		a.principalFloors[msg.Principal] = msg.MinGeneration
	case msg.SessionRef != "":
		if msg.MinGeneration <= max(a.floor, a.sessionFloors[msg.SessionRef]) {
			return false
		}
		a.sessionFloors[msg.SessionRef] = msg.MinGeneration
	default:
		if msg.MinGeneration <= a.floor {
			return false
		}
		a.floor = msg.MinGeneration
	}
	return true
}

func (a *application) generationFloor(b Binding) uint64 {
	return max(a.floor, a.principalFloors[b.Principal], a.sessionFloors[b.SessionRef])
}

func (a *application) pause(sub *subscription, now time.Time, reported uint64) {
	floor := a.generationFloor(sub.binding)
	if reported != 0 && sub.generation >= floor && sub.minGeneration >= floor {
		return
	}
	sub.minGeneration = max(sub.minGeneration, floor)
	sub.version++
	sub.paused = true
	sub.refreshAt = now
	notify(sub.socket.wake)
}

func (a *application) index(sub *subscription, add bool) {
	if sub.binding.Principal == "" {
		return
	}
	addIndex(a.principals, sub.binding.Principal, sub, add)
	addIndex(a.sessionRefs, sub.binding.SessionRef, sub, add)
}

func addIndex(index map[string]map[*subscription]struct{}, key string, sub *subscription, add bool) {
	subs := index[key]
	if add {
		if subs == nil {
			subs = make(map[*subscription]struct{})
			index[key] = subs
		}
		subs[sub] = struct{}{}
		return
	}
	delete(subs, sub)
	if len(subs) == 0 {
		delete(index, key)
	}
}

func (sub *subscription) request(event *Event) AccessRequest {
	b := sub.binding
	return AccessRequest{
		AppID: b.AppID, SocketID: b.SocketID, Channel: b.Channel,
		Principal: b.Principal, SessionRef: b.SessionRef, PresenceUserID: b.PresenceUserID,
		MinGeneration: max(sub.minGeneration, sub.generation), Event: event,
	}
}

func (s *Server) validChannelGrant(d AccessDecision, minimum uint64, start time.Time) bool {
	// Reserve one maintenance tick so an expired authorization disappears
	// from idle presence before the host deadline under normal scheduling.
	if d.TTL <= s.cfg.RefreshInterval {
		return false
	}
	d.TTL -= s.cfg.RefreshInterval
	return validGrant(d, minimum, start)
}

func validGrant(decision AccessDecision, minimum uint64, start time.Time) bool {
	return decision.Allowed && !decision.Unavailable && decision.Generation >= minimum &&
		decision.TTL > 0 && time.Now().Before(start.Add(decision.TTL))
}

func (s *Server) setGrant(sub *subscription, start time.Time, decision AccessDecision) {
	if sub.generation != decision.Generation || sub.checkEvent != decision.CheckEvent {
		sub.version++
	}
	sub.generation = decision.Generation
	sub.minGeneration = max(sub.minGeneration, decision.Generation)
	sub.deadline = start.Add(decision.TTL - s.cfg.RefreshInterval)
	// Refresh before expiry while avoiding unbounded retries as the same
	// underlying snapshot approaches the end of its validity.
	margin := min(decision.TTL/2, 5*time.Second)
	sub.refreshAt = maxTime(sub.deadline.Add(-margin), time.Now().Add(s.cfg.RefreshInterval))
	sub.checkEvent = decision.CheckEvent
	sub.paused = false
	notify(sub.socket.wake)
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func (s *Server) authorize(ctx context.Context, app *application, req []AccessRequest) (time.Time, []AccessDecision, error) {
	start := time.Now()
	select {
	case s.authorization <- struct{}{}:
		defer func() { <-s.authorization }()
	default:
		return start, nil, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.AuthorizeTimeout)
	defer cancel()
	var decisions []AccessDecision
	err := safety.Call(func() error {
		var err error
		decisions, err = app.settings.Authorize(ctx, req)
		return err
	})
	if err != nil || ctx.Err() != nil || len(decisions) != len(req) {
		return start, nil, ErrUnavailable
	}
	return start, decisions, nil
}

type renewal struct {
	sub     *subscription
	version uint64
	request AccessRequest
	payload []byte
}

func (s *Server) maintain(app *application) {
	defer s.done.Done()
	ticker := time.NewTicker(s.cfg.RefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
		case <-app.maintenance:
		}
		now := time.Now()
		s.mu.Lock()
		for _, sock := range app.sockets {
			for key, reg := range sock.bindings {
				if !now.Before(reg.expiry) {
					delete(sock.bindings, key)
				}
			}
			for _, sub := range sock.subs {
				if sub.overflow || (!sub.deadline.IsZero() && !now.Before(sub.deadline)) {
					s.remove(sub)
				}
			}
		}
		s.mu.Unlock()
		notify(app.wake)
	}
}

func (s *Server) renew(app *application) {
	defer s.done.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-s.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-app.wake:
		}
		for ctx.Err() == nil {
			work := s.due(app, time.Now())
			if len(work) == 0 {
				break
			}
			requests := make([]AccessRequest, len(work))
			for i, take := range work {
				requests[i] = take.request
			}
			start, decisions, err := s.authorize(ctx, app, requests)
			s.finishRenewal(work, start, decisions, err)
		}
	}
}

func (s *Server) due(app *application, now time.Time) []renewal {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	due := make([]renewal, 0, batchSize)
	for _, subs := range app.principals {
		for sub := range subs {
			if sub.refreshing || sub.overflow || now.Before(sub.refreshAt) || !now.Before(sub.deadline) {
				continue
			}
			sub.refreshing = true
			due = append(due, renewal{sub: sub, version: sub.version, request: sub.request(nil)})
			if len(due) == batchSize {
				return due
			}
		}
	}
	return due
}

func (s *Server) finishRenewal(work []renewal, start time.Time, decisions []AccessDecision, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, take := range work {
		sub := take.sub
		sub.refreshing = false
		if sub.closed || take.version != sub.version {
			continue
		}
		now := time.Now()
		if !now.Before(sub.deadline) {
			s.remove(sub)
			continue
		}
		if err != nil || decisions[i].Unavailable || decisions[i].Generation < sub.minGeneration {
			s.pauseForRetry(sub, now)
			continue
		}
		decision := decisions[i]
		switch {
		case !decision.Allowed:
			s.remove(sub)
		case s.validChannelGrant(decision, sub.minGeneration, start):
			s.setGrant(sub, start, decision)
		default:
			s.pauseForRetry(sub, now)
		}
	}
}

func (s *Server) pauseForRetry(sub *subscription, now time.Time) {
	if !sub.paused {
		sub.paused = true
		sub.version++
	}
	sub.refreshAt = now.Add(max(s.cfg.RefreshInterval, 250*time.Millisecond))
}

func (s *Server) validateEventBatch(ctx context.Context, app *application, work []renewal) error {
	req := make([]AccessRequest, len(work))
	event := *work[0].request.Event
	for i, take := range work {
		req[i] = take.request
		req[i].Event = &event
	}
	start, decisions, err := s.authorize(ctx, app, req)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrUnavailable
	}
	for i, take := range work {
		sub := take.sub
		decision := decisions[i]
		if sub.version != take.version || !sub.canDeliver(time.Now()) ||
			!validGrant(decision, max(sub.generation, sub.minGeneration), start) {
			continue
		}
		s.enqueue(sub.socket, frame{
			payload: take.payload, sub: sub, disclose: true, business: true,
			eventVersion: take.version, eventUntil: start.Add(decision.TTL),
		})
	}
	return nil
}
