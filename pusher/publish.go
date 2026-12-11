package pusher

import (
	"context"
	"crypto/hmac"
	"crypto/md5" //nolint:gosec // The Pusher protocol uses an MD5 body digest inside HMAC-SHA256.
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	authTimeTolerance               = 600
	maxPolicyPublicationRecipients  = 10000
	maxConcurrentPolicyPublications = 8
)

func validAppValue(value string) bool {
	return validName(value, "_-", 128)
}

func validChannel(value string) bool {
	if strings.HasPrefix(value, "cache-") ||
		strings.HasPrefix(value, "private-cache-") || strings.HasPrefix(value, "presence-cache-") {
		return false
	}
	return validName(value, "_-=@,.;", maxNameBytes)
}

func validName(value, extras string, maxLen int) bool {
	if value == "" || len(value) > maxLen {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || strings.ContainsRune(extras, r) {
			continue
		}
		return false
	}
	return true
}

func validSocketID(value string) bool {
	a, b, ok := strings.Cut(value, ".")
	if !ok || a == "" || b == "" || len(value) > 40 {
		return false
	}
	for _, part := range []string{a, b} {
		for _, r := range part {
			if r < '0' || r > '9' {
				return false
			}
		}
	}
	return true
}

func sign(secret, input string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = io.WriteString(mac, input)
	return hex.AppendEncode(nil, mac.Sum(nil))
}

func verifySubscription(app App, socketID string, sub channelCommand) bool {
	if !isRestricted(sub.Channel) {
		return true
	}
	key, sig, hasKey := strings.Cut(sub.Auth, ":")
	if !hasKey || key != app.Key {
		return false
	}
	signed := socketID + ":" + sub.Channel
	if stringsPresence(sub.Channel) {
		if sub.ChannelData == "" {
			return false
		}
		signed += ":" + sub.ChannelData
	}
	return hmac.Equal(sign(app.Secret, signed), []byte(sig))
}

type publication struct {
	Name     string          `json:"name"`
	Data     *string         `json:"data"`
	Channel  json.RawMessage `json:"channel"`
	Channels json.RawMessage `json:"channels"`
	SocketID string          `json:"socket_id"` //nolint:tagliatelle // Pusher wire name.
}

func (input publication) channelNames() ([]string, error) {
	if (input.Channel == nil) == (input.Channels == nil) {
		return nil, ErrInvalid
	}
	if input.Channel == nil {
		var channels []string
		err := json.Unmarshal(input.Channels, &channels)
		return channels, err
	}
	var channel string
	err := json.Unmarshal(input.Channel, &channel)
	return []string{channel}, err
}

func (s *Server) servePublication(w http.ResponseWriter, r *http.Request) {
	appID, found := strings.CutPrefix(r.URL.Path, "/apps/")
	appID, suffix := strings.CutSuffix(appID, "/events")
	app := s.byID[appID]
	if !found || !suffix || app == nil {
		http.NotFound(w, r)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(s.cfg.MaxMessageBytes)))
	if err != nil {
		http.Error(w, "invalid request body", http.StatusRequestEntityTooLarge)
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || !verifyPublication(app.settings, query, r.URL.Path, body, time.Now().Unix()) {
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	var input publication
	if json.Unmarshal(body, &input) != nil || input.Data == nil {
		http.Error(w, "invalid event", http.StatusBadRequest)
		return
	}
	channels, err := input.channelNames()
	if err != nil {
		http.Error(w, "invalid event", http.StatusBadRequest)
		return
	}
	event := Event{Name: input.Name, Data: *input.Data}
	if err := s.publish(r.Context(), appID, channels, event, input.SocketID, true, nil); err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, ErrInvalid) {
			status = http.StatusBadRequest
		}
		http.Error(w, "publication not accepted", status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, "{}")
}

func verifyPublication(app App, query url.Values, path string, body []byte, unixNow int64) bool {
	for _, values := range query {
		if len(values) != 1 {
			return false
		}
	}
	if query.Get("auth_key") != app.Key || query.Get("auth_version") != "1.0" {
		return false
	}
	stamp, err := strconv.ParseInt(query.Get("auth_timestamp"), 10, 64)
	if err != nil || stamp < unixNow-authTimeTolerance || stamp > unixNow+authTimeTolerance {
		return false
	}
	sum := md5.Sum(body) //nolint:gosec // The body digest is authenticated by HMAC-SHA256.
	if hex.EncodeToString(sum[:]) != query.Get("body_md5") {
		return false
	}
	keys := make([]string, 0, len(query))
	for key := range query {
		if key != "auth_signature" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	params := make([]string, 0, len(keys))
	for _, key := range keys {
		params = append(params, key+"="+query.Get(key))
	}
	isSigned := http.MethodPost + "\n" + path + "\n" + strings.Join(params, "&")
	return hmac.Equal(sign(app.Secret, isSigned), []byte(query.Get("auth_signature")))
}

// Publish schedules one event for the selected channels. Channels and the
// optional socket exclusion belong to appID. At most 10,000 subscriptions may
// require an event decision for one publication. At most eight such publications
// may hold an audience snapshot across the server. An admission failure returns
// ErrUnavailable before enqueue. An invalid message, including a frame that
// exceeds the queue byte limit, returns ErrInvalid. Once admitted, individual
// delivery is best effort. Publish waits for the event policy checks it admits.
// Those checks stop when ctx is canceled or the server shuts down.
func (s *Server) Publish(ctx context.Context, appID string, channels []string, event Event, exceptSocket string) error {
	return s.publish(ctx, appID, channels, event, exceptSocket, false, nil)
}

func (s *Server) publish(
	ctx context.Context, appID string, channels []string, event Event, exceptSocket string, background bool, sender *socket,
) error {
	return s.publishRouted(ctx, peerPublication{
		appID: appID, channels: channels, event: event, exceptSocket: exceptSocket,
	}, background, sender, true)
}

type peerPublication struct {
	appID          string
	channels       []string
	event          Event
	exceptSocket   string
	presenceSender string
}

// receivePeer takes the normal recipient authorization path, but does not
// republish a publication already accepted by another node.
func (s *Server) receivePeer(ctx context.Context, message peerPublication) error {
	return s.publishRouted(ctx, message, true, nil, false)
}

func (s *Server) publishRouted(
	ctx context.Context, msg peerPublication, background bool, sender *socket, relay bool,
) error {
	app := s.byID[msg.appID]
	if app == nil {
		return ErrInvalid
	}
	encoded, err := s.preparePublication(msg.channels, msg.event, msg.exceptSocket)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if msg.presenceSender != "" {
		if len(msg.channels) != 1 || !stringsPresence(msg.channels[0]) ||
			!strings.HasPrefix(msg.event.Name, clientEventPrefix) || !validPresenceID(msg.presenceSender) {
			return ErrInvalid
		}
		if err := encoded.setPresenceSender(msg.presenceSender, s.cfg.MaxQueuedBytes); err != nil {
			return err
		}
	}
	var admitRelay func(string) error
	if relay && s.relay != nil {
		msg.event = encoded.event
		admitRelay, err = s.preparePeerRelay(msg, sender != nil && stringsPresence(msg.channels[0]))
		if err != nil {
			return err
		}
	}
	pending, err := s.admitPublication(app, msg.channels, encoded, msg.exceptSocket, sender, admitRelay)
	if err != nil {
		return err
	}

	if len(pending) == 0 {
		return nil
	}
	if background {
		//nolint:contextcheck // Accepted HTTP and client events transfer publication ownership to the server.
		go s.deliverPublication(s.publicationContext, app, encoded.event, pending)
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.publicationContext, cancel) //nolint:contextcheck // Also cancel on server shutdown.
	defer stop()
	s.deliverPublication(ctx, app, encoded.event, pending)
	return nil
}

func (s *Server) preparePeerRelay(msg peerPublication, presenceClientEvent bool) (func(string) error, error) {
	msg.channels = slices.Clone(msg.channels)
	if presenceClientEvent {
		// Only presence events need relay preparation under the lock: their
		// sender is read from the still-authorized membership at admission.
		return func(userID string) error {
			msg.presenceSender = userID
			admit, err := s.relay(msg)
			if err != nil {
				return err
			}
			return admit()
		}, nil
	}
	admit, err := s.relay(msg)
	if err != nil {
		return nil, err
	}
	return func(string) error { return admit() }, nil
}

func (s *Server) deliverPublication(ctx context.Context, app *application, event Event, pending []eventCandidate) {
	defer s.done.Done()
	defer s.releasePolicyPublication()
	for len(pending) != 0 && ctx.Err() == nil {
		n := min(len(pending), batchSize)
		s.validateEventBatch(ctx, app, event, pending[:n])
		s.discardUnapproved(pending[:n])
		pending = pending[n:]
	}
	s.discardUnapproved(pending)
}

type encodedPublication struct {
	event          Event
	longestChannel string
	longestFrame   []byte
	presenceSender string
}

func (s *Server) preparePublication(channels []string, event Event, exceptSocket string) (encodedPublication, error) {
	if len(channels) == 0 || len(channels) > maxAudienceSize || (exceptSocket != "" && !validSocketID(exceptSocket)) {
		return encodedPublication{}, ErrInvalid
	}
	if event.Name == "" || len(event.Name) > maxNameBytes || strings.HasPrefix(event.Name, "pusher:") ||
		strings.HasPrefix(event.Name, "pusher_internal:") || strings.ContainsFunc(event.Name, unicode.IsControl) ||
		!utf8.ValidString(event.Name) || !utf8.ValidString(event.Data) || len(event.Data) > s.cfg.MaxEventBytes {
		return encodedPublication{}, ErrInvalid
	}
	longest := ""
	for _, name := range channels {
		if !validChannel(name) {
			return encodedPublication{}, ErrInvalid
		}
		if encryptedChannel(name) {
			if len(channels) != 1 {
				return encodedPublication{}, ErrInvalid
			}
			data, err := normalizeCiphertext(event.Data)
			if err != nil {
				return encodedPublication{}, err
			}
			event.Data = data
		}
		if len(name) > len(longest) {
			longest = name
		}
	}
	// Valid channel names use ASCII characters that JSON does not escape.
	// Encoding the longest name checks the wire size for every target channel.
	payload := encode(event.Name, longest, event.Data)
	if len(payload) > s.cfg.MaxQueuedBytes {
		return encodedPublication{}, ErrInvalid
	}
	return encodedPublication{event: event, longestChannel: longest, longestFrame: payload}, nil
}

// A presence client event carries the signed membership ID, never client input.
func (encoded *encodedPublication) setPresenceSender(userID string, maxQueuedBytes int) error {
	if userID == "" {
		return nil
	}
	encoded.presenceSender = userID
	encoded.longestFrame = encodePresenceEvent(encoded.event.Name, encoded.longestChannel, encoded.event.Data, userID)
	if len(encoded.longestFrame) > maxQueuedBytes {
		return ErrInvalid
	}
	return nil
}

func (encoded encodedPublication) frameFor(channel string) []byte {
	if channel == encoded.longestChannel {
		return encoded.longestFrame
	}
	return encodePresenceEvent(encoded.event.Name, channel, encoded.event.Data, encoded.presenceSender)
}

type publicationChannel struct {
	name  string
	topic *channel
}

type eventCandidate struct {
	sub  *subscription
	slot *pendingPublication
}

// A pending publication owns its place in the subscription's queue while the
// host checks it. The server mutex protects the slot and the queue.
type pendingPublication struct {
	version           uint64
	until             time.Time // Expiry of a positive event decision.
	waitingGeneration uint64    // Nonzero until the channel authorizes this generation.
	discarded         bool
}

func (f frame) awaitingPolicy() bool {
	return f.pending != nil && (f.pending.until.IsZero() || f.pending.waitingGeneration != 0)
}

func (f frame) policyDeadline() time.Time {
	if f.pending == nil {
		return time.Time{}
	}
	return f.pending.until
}

func (f frame) policyStale(now time.Time) bool {
	return f.pending != nil && (f.pending.version != f.sub.version ||
		(!f.pending.until.IsZero() && !now.Before(f.pending.until)))
}

// rebasePendingEvents preserves unresolved event checks across a channel grant
// change. A fresh grant also releases positive decisions for its generation.
// Slots fenced by an invalidation or a failed grant still have an older version.
func (sub *subscription) rebasePendingEvents(previousVersion, confirmedGeneration uint64) {
	for _, f := range sub.socket.queue {
		slot := f.pending
		if f.sub != sub || slot == nil || slot.version != previousVersion {
			continue
		}
		if slot.until.IsZero() || (slot.waitingGeneration != 0 && slot.waitingGeneration == confirmedGeneration) {
			slot.version = sub.version
			slot.waitingGeneration = 0
		}
	}
}

func (c eventCandidate) canCheck(now time.Time) bool {
	sub := c.sub
	return !c.slot.discarded && sub.version == c.slot.version && sub.topic != nil &&
		publicationEligible(sub, "", now) && sub.acceptsEventCheck()
}

// A generation observed by an event check pauses writes until the channel
// confirms it. New events can still reserve a slot and run their own checks.
func (sub *subscription) acceptsEventCheck() bool {
	return !sub.paused || sub.eventRenewing
}

// Discover the size of the policy audience and reserve space for it before
// enqueueing even the ordinary part of a mixed publication.
func (s *Server) admitPublication(
	app *application, names []string, encoded encodedPublication, exceptSocket string, sender *socket, admitRelay func(string) error,
) ([]eventCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrUnavailable
	}
	now := time.Now()
	if sender != nil {
		if _, ready := s.protectedWriterDeadline(sender, now); !ready {
			return nil, ErrUnavailable
		}
		sub := sender.subs[names[0]]
		if sub == nil || sub.topic == nil || sub.paused || !publicationEligible(sub, "", now) {
			return nil, ErrInvalid
		}
		if err := encoded.setPresenceSender(sub.userID, s.cfg.MaxQueuedBytes); err != nil {
			return nil, err
		}
	}
	channels := make([]publicationChannel, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		topic := app.channels[name]
		if _, duplicate := seen[name]; duplicate || topic == nil {
			continue
		}
		seen[name] = struct{}{}
		channels = append(channels, publicationChannel{name: name, topic: topic})
	}

	count, err := s.policyAudience(app, channels, exceptSocket, now)
	if err != nil {
		return nil, err
	}
	if admitRelay != nil {
		if err := admitRelay(encoded.presenceSender); err != nil {
			return nil, err
		}
	}
	pending := s.queuePublication(channels, encoded, exceptSocket, now, count)
	if len(pending) > 0 {
		s.policyPublications++
		// Shutdown seals admission before waiting on this reservation.
		s.done.Add(1)
	}
	return pending, nil
}

func (s *Server) policyAudience(
	app *application, channels []publicationChannel, exceptSocket string, now time.Time,
) (int, error) {
	count := 0
	if app.settings.Protected {
		for _, ch := range channels {
			for _, sub := range ch.topic.subscriptions {
				if sub.checkEvent && publicationEligible(sub, exceptSocket, now) {
					count++
					if count > maxPolicyPublicationRecipients || s.policyPublications >= maxConcurrentPolicyPublications {
						return 0, ErrUnavailable
					}
				}
			}
		}
	}
	return count, nil
}

func (s *Server) releasePolicyPublication() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.policyPublications--
}

func (s *Server) queuePublication(
	channels []publicationChannel, encoded encodedPublication, exceptSocket string, now time.Time, count int,
) []eventCandidate {
	pending := make([]eventCandidate, 0, count)
	for _, ch := range channels {
		var payload []byte
		for _, sub := range ch.topic.subscriptions {
			if !publicationEligible(sub, exceptSocket, now) {
				continue
			}
			if payload == nil {
				payload = encoded.frameFor(ch.name)
			}
			f := frame{payload: payload, sub: sub, business: true}
			if sub.checkEvent {
				f.pending = &pendingPublication{version: sub.version}
			}
			if s.enqueue(sub.socket, f) && f.pending != nil {
				pending = append(pending, eventCandidate{sub: sub, slot: f.pending})
			}
		}
	}
	return pending
}

func (s *Server) discardUnapproved(work []eventCandidate) {
	if len(work) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, take := range work {
		if !take.slot.discarded && (take.slot.until.IsZero() || take.slot.version != take.sub.version) {
			sock := take.sub.socket
			sock.purgeFrames(func(f frame) bool { return f.pending == take.slot })
			notify(sock.wake)
		}
	}
}

func publicationEligible(sub *subscription, exceptSocket string, now time.Time) bool {
	sock := sub.socket
	return sock.id != exceptSocket && !sock.closed && !sock.retry && !sub.closed && !sub.overflow &&
		(sub.deadline.IsZero() || now.Before(sub.deadline)) && (!sub.checkEvent || sub.acceptsEventCheck())
}
