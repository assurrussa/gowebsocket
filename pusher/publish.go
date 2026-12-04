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
	if strings.HasPrefix(value, "private-encrypted-") || strings.HasPrefix(value, "cache-") ||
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
	if err := s.publish(r.Context(), appID, channels, event, input.SocketID, true); err != nil {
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
// ErrUnavailable before enqueue. Once admitted, individual delivery is best effort.
func (s *Server) Publish(ctx context.Context, appID string, channels []string, event Event, exceptSocket string) error {
	return s.publish(ctx, appID, channels, event, exceptSocket, false)
}

func (s *Server) publish(
	ctx context.Context, appID string, channels []string, event Event, exceptSocket string, background bool,
) error {
	app := s.byID[appID]
	if app == nil || !s.validPublication(channels, event, exceptSocket) {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pending, err := s.admitPublication(app, channels, event, exceptSocket, background)
	if err != nil || len(pending) == 0 {
		return err
	}
	if background {
		go func() {
			defer s.done.Done()
			s.deliverPublication(s.publicationContext, app, event, pending)
		}()
	} else {
		s.deliverPublication(ctx, app, event, pending)
	}
	return nil
}

func (s *Server) deliverPublication(ctx context.Context, app *application, event Event, pending []eventCandidate) {
	defer s.releasePolicyPublication()
	for len(pending) != 0 && ctx.Err() == nil {
		n := min(len(pending), batchSize)
		s.validateEventBatch(ctx, app, event, pending[:n])
		s.discardUnapproved(pending[:n])
		pending = pending[n:]
	}
	s.discardUnapproved(pending)
}

func (s *Server) validPublication(channels []string, event Event, exceptSocket string) bool {
	if len(channels) == 0 || len(channels) > maxAudienceSize || (exceptSocket != "" && !validSocketID(exceptSocket)) {
		return false
	}
	if event.Name == "" || len(event.Name) > maxNameBytes || strings.HasPrefix(event.Name, "pusher:") ||
		strings.HasPrefix(event.Name, "pusher_internal:") || strings.ContainsFunc(event.Name, unicode.IsControl) ||
		!utf8.ValidString(event.Name) || !utf8.ValidString(event.Data) || len(event.Data) > s.cfg.MaxEventBytes {
		return false
	}
	for _, name := range channels {
		if !validChannel(name) {
			return false
		}
	}
	return true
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
	version   uint64
	until     time.Time
	discarded bool
}

func (f frame) awaitingPolicy() bool {
	return f.pending != nil && f.pending.until.IsZero()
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

// Discover the size of the policy audience and reserve space for it before
// enqueueing even the ordinary part of a mixed publication.
func (s *Server) admitPublication(
	app *application, names []string, event Event, exceptSocket string, background bool,
) ([]eventCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrUnavailable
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

	now := time.Now()
	count := 0
	if app.settings.Protected {
		for _, ch := range channels {
			for conn, sub := range ch.topic.subscriptions {
				if sub.checkEvent && !sub.paused && publicationEligible(sub, conn.id, exceptSocket, now) {
					count++
					if count > maxPolicyPublicationRecipients || s.policyPublications >= maxConcurrentPolicyPublications {
						return nil, ErrUnavailable
					}
				}
			}
		}
	}
	pending := s.queuePublication(channels, event, exceptSocket, now, count)
	if len(pending) > 0 {
		s.policyPublications++
		if background {
			// Shutdown seals admission before waiting on this reservation.
			s.done.Add(1)
		}
	}
	return pending, nil
}

func (s *Server) releasePolicyPublication() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.policyPublications--
}

func (s *Server) queuePublication(
	channels []publicationChannel, event Event, exceptSocket string, now time.Time, count int,
) []eventCandidate {
	pending := make([]eventCandidate, 0, count)
	for _, ch := range channels {
		var payload []byte
		for conn, sub := range ch.topic.subscriptions {
			if !publicationEligible(sub, conn.id, exceptSocket, now) || sub.checkEvent && sub.paused {
				continue
			}
			if payload == nil {
				payload = encode(event.Name, ch.name, event.Data)
			}
			f := frame{payload: payload, sub: sub, business: true}
			if sub.checkEvent {
				f.pending = &pendingPublication{version: sub.version}
			}
			if s.enqueue(conn, f) && f.pending != nil {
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
		if take.slot.until.IsZero() && !take.slot.discarded {
			sock := take.sub.socket
			sock.purgeFrames(func(f frame) bool { return f.pending == take.slot })
			notify(sock.wake)
		}
	}
}

func publicationEligible(sub *subscription, socketID, exceptSocket string, now time.Time) bool {
	return socketID != exceptSocket && !sub.closed && !sub.overflow &&
		(sub.deadline.IsZero() || now.Before(sub.deadline))
}
