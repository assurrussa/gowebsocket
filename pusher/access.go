package pusher

import (
	"context"
	"sync"
	"time"

	"github.com/assurrussa/gowebsocket/internal/safety"
)

const (
	maxGenerationFloors = 10000
	maxIdentityBytes    = 512
)

// Register binds a protected channel to a verified host identity. Only trusted
// callers may use this API. The binding alone does not enter the channel.
func (s *Server) Register(binding Binding) error {
	if !isRestricted(binding.Channel) || !validChannel(binding.Channel) || binding.Principal == "" ||
		binding.SessionRef == "" || len(binding.Principal) > maxIdentityBytes || len(binding.SessionRef) > maxIdentityBytes ||
		(stringsPresence(binding.Channel) && !validPresenceID(binding.PresenceUserID)) ||
		(!stringsPresence(binding.Channel) && binding.PresenceUserID != "") {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	app := s.byID[binding.AppID]
	if s.closed || app == nil || !app.settings.Protected {
		return ErrUnavailable
	}
	c := app.sockets[binding.SocketID]
	if c == nil || c.closed || c.retry {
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
	// Echo can acquire all bindings together even though the socket processes
	// subscribe commands in order. Keep them long enough for that queue.
	lifetime := bindingGrace + time.Duration(s.cfg.MaxChannelsPerConnection)*s.cfg.AuthorizeTimeout
	c.bindings[binding.Channel] = registration{binding: binding, expiry: time.Now().Add(lifetime)}
	return nil
}

// Invalidate pauses affected protected subscriptions. The writer checks the
// updated state even for queued frames, and renewal revalidates with the host.
func (s *Server) Invalidate(message Invalidation) error {
	if (message.Principal != "" && message.SessionRef != "") ||
		len(message.Principal) > maxIdentityBytes || len(message.SessionRef) > maxIdentityBytes {
		return ErrInvalid
	}
	s.mu.Lock()
	app := s.byID[message.AppID]
	if s.closed || app == nil || !app.settings.Protected {
		s.mu.Unlock()
		return ErrUnavailable
	}
	writes := app.invalidate(message)
	s.mu.Unlock()
	for _, done := range writes {
		<-done
	}
	return nil
}

func (a *application) invalidate(message Invalidation) []<-chan struct{} {
	changed := a.advanceFloor(message)
	all := message.Principal == "" && message.SessionRef == ""
	if len(a.principalFloors)+len(a.sessionFloors) > maxGenerationFloors {
		for _, floors := range []map[string]uint64{a.principalFloors, a.sessionFloors} {
			for _, floor := range floors {
				a.floor = max(a.floor, floor)
			}
			clear(floors)
		}
		all = true
	}
	if changed {
		a.fencePending(message, all)
	}
	now := time.Now()
	var writes []<-chan struct{}
	apply := func(sub *subscription) {
		if changed && !sub.closed {
			a.pause(sub, now, message.MinGeneration)
		}
		if sub.writing && (message.MinGeneration == 0 || sub.writeGeneration < a.generationFloor(sub.binding)) {
			if sub.writeDone == nil {
				sub.writeDone = make(chan struct{})
			}
			writes = append(writes, sub.writeDone)
		}
	}
	switch {
	case all:
		for _, sockets := range a.principals {
			for sub := range sockets {
				apply(sub)
			}
		}
	case message.Principal != "":
		for sub := range a.principals[message.Principal] {
			apply(sub)
		}
	default:
		for sub := range a.sessionRefs[message.SessionRef] {
			apply(sub)
		}
	}
	if changed {
		notify(a.wake)
	}
	return writes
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
	sub.scheduleAuthorization(floor, now)
}

func (sub *subscription) scheduleAuthorization(minimum uint64, now time.Time) {
	sub.minGeneration = max(sub.minGeneration, minimum)
	sub.version++
	sub.paused = true
	sub.refreshAt = now
	sub.preciseRefresh = true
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
	d.TTL -= s.minRenewalDelay()
	return validGrant(d, minimum, start)
}

func (s *Server) minRenewalDelay() time.Duration {
	// A source can keep returning the same absolute expiry. Bound how fast we
	// recheck it as the remaining lifetime approaches zero.
	return min(s.cfg.RefreshInterval, 5*time.Millisecond)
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
	now := time.Now()
	minimum := s.minRenewalDelay()
	elapsed := now.Sub(start)
	renewalBudget := elapsed + minimum
	// Leave time for another check with the observed latency and bound retries
	// as the same underlying snapshot approaches the end of its validity.
	margin := max(min(decision.TTL/2, 5*time.Second), renewalBudget)
	slack := sub.deadline.Sub(now) - elapsed
	gap := max(minimum, min(s.cfg.RefreshInterval, slack/2))
	sub.refreshAt = maxTime(sub.deadline.Add(-margin), now.Add(gap))
	// Use the exact time when waiting one tick could spend the renewal budget.
	sub.preciseRefresh = sub.deadline.Add(-renewalBudget).Sub(sub.refreshAt) <= s.cfg.RefreshInterval
	sub.checkEvent = decision.CheckEvent
	sub.paused = false
	notify(sub.socket.wake)
	if sub.preciseRefresh && sub.refreshAt.Sub(now) < s.cfg.RefreshInterval {
		notify(sub.socket.app.wake)
	}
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
}

func (s *Server) maintain(app *application) {
	defer s.done.Done()
	ticker := time.NewTicker(s.cfg.RefreshInterval)
	defer ticker.Stop()
	for {
		var tick bool
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			tick = true
		case <-app.maintenance:
		}
		now := time.Now()
		s.mu.Lock()
		if tick {
			app.renewThrough = now
		}
		for _, sock := range app.sockets {
			for key, reg := range sock.bindings {
				if !now.Before(reg.expiry) {
					delete(sock.bindings, key)
				}
			}
			for _, sub := range sock.subs {
				if sub.topic != nil && (sub.overflow || (!sub.deadline.IsZero() && !now.Before(sub.deadline))) {
					s.suspend(sub)
				}
			}
		}
		s.mu.Unlock()
		notify(app.wake)
	}
}

// suspend ends fanout and presence immediately. The subscription still occupies
// its existing socket slot and can be checked by the regular renewal workers.
func (s *Server) suspend(sub *subscription) {
	if sub.binding.Principal == "" {
		s.remove(sub)
		return
	}
	sub.paused = true
	s.detach(sub)
	notify(sub.socket.app.wake)
}

// Renewing one app in parallel allows a burst of aligned leases to fit in
// the renewal margin even when several batches take most of their timeout.
// Individual calls still pass through the server-wide authorization limit.
const renewalWorkers = 8

func (s *Server) authorizeRenewal(
	ctx context.Context, app *application, requests []AccessRequest,
) (time.Time, []AccessDecision, error) {
	select {
	case app.renewalSlots <- struct{}{}:
		defer func() { <-app.renewalSlots }()
	case <-s.stop:
		return time.Now(), nil, ErrUnavailable
	case <-ctx.Done():
		return time.Now(), nil, ctx.Err()
	}
	select {
	case <-s.stop:
		return time.Now(), nil, ErrUnavailable
	case <-ctx.Done():
		return time.Now(), nil, ctx.Err()
	default:
		return s.authorize(ctx, app, requests)
	}
}

func (s *Server) renew(app *application) {
	defer s.done.Done()
	ctx, cancel := context.WithCancel(context.Background())
	work := make(chan []renewal, renewalWorkers)
	finished := make(chan struct{}, renewalWorkers)
	var workers sync.WaitGroup
	for range renewalWorkers {
		workers.Go(func() { s.renewWorker(ctx, app, work, finished) })
	}
	defer func() {
		cancel()
		workers.Wait()
	}()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var renewAt <-chan time.Time
	active := 0
	for {
		select {
		case <-s.stop:
			return
		case <-app.wake:
		case <-renewAt:
		case <-finished:
			active--
		}
		timer.Stop()
		renewAt = nil
		for active < renewalWorkers {
			batch, next := s.due(app, time.Now())
			if len(batch) == 0 {
				if !next.IsZero() {
					timer.Reset(time.Until(next))
					renewAt = timer.C
				}
				break
			}
			// The dispatcher reserves at most one batch per worker.
			// A batch stays active until its completion is read.
			work <- batch
			active++
		}
	}
}

func (s *Server) renewWorker(ctx context.Context, app *application, work <-chan []renewal, finished chan<- struct{}) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case batch := <-work:
			requests := make([]AccessRequest, len(batch))
			for i, take := range batch {
				requests[i] = take.request
			}
			start, decisions, err := s.authorizeRenewal(ctx, app, requests)
			s.finishRenewal(batch, start, decisions, err)
			finished <- struct{}{}
		}
	}
}

func (s *Server) due(app *application, now time.Time) ([]renewal, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, time.Time{}
	}
	due := make([]renewal, 0, batchSize)
	var next time.Time
	for _, subs := range app.principals {
		for sub := range subs {
			if sub.closed || sub.refreshing || sub.socket.retry {
				continue
			}
			if sub.preciseRefresh {
				if now.Before(sub.refreshAt) {
					next = deadlineBefore(next, sub.refreshAt)
					continue
				}
			} else if sub.refreshAt.After(app.renewThrough) {
				continue
			}
			sub.refreshing = true
			due = append(due, renewal{sub: sub, version: sub.version, request: sub.request(nil)})
			if len(due) == batchSize {
				return due, time.Time{}
			}
		}
	}
	return due, next
}

func (s *Server) finishRenewal(work []renewal, start time.Time, decisions []AccessDecision, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, take := range work {
		var decision AccessDecision
		if err == nil {
			decision = decisions[i]
		}
		s.applyRenewal(take, start, decision, err)
	}
}

// applyRenewal applies a result with the server mutex held.
func (s *Server) applyRenewal(take renewal, start time.Time, decision AccessDecision, err error) bool {
	sub := take.sub
	sub.refreshing = false
	if sub.closed || sub.socket.retry || take.version != sub.version {
		return false
	}
	now := time.Now()
	if sub.topic != nil && (sub.overflow || !now.Before(sub.deadline)) {
		s.suspend(sub)
	}
	switch {
	case err != nil || decision.Unavailable || decision.Generation < sub.minGeneration:
		s.pauseForRetry(sub, now)
	case !decision.Allowed:
		s.remove(sub)
	case s.validChannelGrant(decision, sub.minGeneration, start):
		if sub.topic == nil {
			// Delivery and roster updates could have been missed. Stock Echo
			// needs a new connection to rebuild its state from a fresh grant.
			sub.socket.requestRetry()
			return false
		}
		s.setGrant(sub, start, decision)
		if sub.version != take.version {
			sub.resumeEvents(take.version)
		}
		return true
	default:
		s.pauseForRetry(sub, now)
	}
	return false
}

func (s *Server) pauseForRetry(sub *subscription, now time.Time) {
	if !sub.paused {
		sub.paused = true
		sub.version++
	}
	delay := 250 * time.Millisecond
	if sub.topic == nil {
		delay = time.Second
	}
	sub.refreshAt = now.Add(max(s.cfg.RefreshInterval, delay))
	sub.preciseRefresh = false
}

type eventRenewal struct {
	channel renewal
	slot    *pendingPublication
	event   AccessDecision
}

func (s *Server) validateEventBatch(ctx context.Context, app *application, event Event, work []eventCandidate) {
	// The callback receives its own copy; it cannot modify the publication
	// data that will be sent to clients.
	authorityEvent := event
	pending, req := s.eventRequests(work, &authorityEvent)
	if len(req) == 0 {
		return
	}
	start, decisions, err := s.authorize(ctx, app, req)
	if err != nil {
		return
	}
	checks := s.applyEventDecisions(app, start, pending, decisions)
	if len(checks) != 0 {
		s.renewForEvent(ctx, app, start, checks)
	}
}

func (s *Server) applyEventDecisions(
	app *application, start time.Time, pending []eventCandidate, decisions []AccessDecision,
) []eventRenewal {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	var checks []eventRenewal
	for i, take := range pending {
		sub := take.sub
		decision := decisions[i]
		now := time.Now()
		if take.slot.discarded || sub.version != take.slot.version || !sub.canDeliver(now) || decision.Unavailable {
			continue
		}
		if decision.Generation > sub.generation {
			// An event lookup can see a newer policy before its invalidation
			// reaches the gateway. Renew the channel at that generation.
			sub.scheduleAuthorization(decision.Generation, now)
			if !validGrant(decision, sub.minGeneration, start) {
				notify(app.wake)
				continue
			}
			take.slot.version = sub.version
			if sub.refreshing {
				// Keep the positive decision in its queue slot while the
				// current renewal finishes and a fresh one can catch up.
				take.slot.until = start.Add(decision.TTL)
				take.slot.waitingGeneration = decision.Generation
				notify(app.wake)
				continue
			}
			sub.refreshing = true
			checks = append(checks, eventRenewal{
				channel: renewal{sub: sub, version: sub.version, request: sub.request(nil)},
				slot:    take.slot,
				event:   decision,
			})
			continue
		}
		approveEvent(sub, take.slot, start, decision)
	}
	return checks
}

func (s *Server) renewForEvent(ctx context.Context, app *application, eventStart time.Time, checks []eventRenewal) {
	requests := make([]AccessRequest, len(checks))
	for i, check := range checks {
		requests[i] = check.channel.request
	}
	start, decisions, err := s.authorizeRenewal(ctx, app, requests)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	for i, check := range checks {
		var decision AccessDecision
		if err == nil {
			decision = decisions[i]
		}
		if s.applyRenewal(check.channel, start, decision, err) {
			approveEvent(check.channel.sub, check.slot, eventStart, check.event)
		}
	}
}

// approveEvent makes the existing queue slot writable. It is called under s.mu.
func approveEvent(sub *subscription, slot *pendingPublication, start time.Time, decision AccessDecision) {
	if slot.discarded || decision.Generation != sub.generation || !sub.canDeliver(time.Now()) ||
		!validGrant(decision, sub.minGeneration, start) {
		return
	}
	slot.version = sub.version
	slot.until = start.Add(decision.TTL)
	notify(sub.socket.wake)
}

func (s *Server) eventRequests(work []eventCandidate, event *Event) ([]eventCandidate, []AccessRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil
	}
	pending := make([]eventCandidate, 0, len(work))
	requests := make([]AccessRequest, 0, len(work))
	now := time.Now()
	for _, take := range work {
		sub := take.sub
		if !take.slot.discarded && !sub.socket.retry && sub.version == take.slot.version && sub.canDeliver(now) {
			pending = append(pending, take)
			requests = append(requests, sub.request(event))
		}
	}
	return pending, requests
}
