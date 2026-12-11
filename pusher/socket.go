package pusher

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	ws "github.com/fasthttp/websocket"
)

const (
	writeTimeout        = 2 * time.Second
	maxCommandBytes     = 16 << 10
	eventSubscribed     = "pusher_internal:subscription_succeeded"
	eventError          = "pusher:subscription_error"
	subscriptionRefused = "Subscription refused"
	closeProtocol       = 4007
	closeRetryLater     = 4100
	privatePrefix       = "private-"
	presencePrefix      = "presence-"
)

var errRetrySocket = errors.New("pusher: socket needs to resubscribe")

type socket struct {
	// Client event rate is maintained by the single reader.
	clientWindow time.Time
	clientCount  int

	server     *Server
	app        *application
	id         string
	principal  string
	sessionRef string
	ws         *ws.Conn
	stop       context.CancelFunc
	wake       chan struct{}
	subs       map[string]*subscription
	bindings   map[string]registration
	queue      []frame
	bytes      int
	closed     bool
	retry      bool
}

type subscription struct {
	socket         *socket
	topic          *channel // nil after suspension or removal from fanout
	name           string
	userID         string
	peerLeaseID    string
	info           map[string]any
	rawInfo        json.RawMessage
	binding        Binding
	generation     uint64
	minGeneration  uint64
	version        uint64
	deadline       time.Time
	refreshAt      time.Time
	preciseRefresh bool
	paused         bool
	refreshing     bool
	eventRenewing  bool // A newer event generation paused delivery while the channel is rechecked.
	overflow       bool
	checkEvent     bool
	closed         bool
	queuedBytes    int
	queuedMessages int

	// Only the socket's single writer commits a frame. A revocation waiting
	// on that write creates writeDone lazily under the server mutex.
	writing         bool
	writeGeneration uint64
	writeDone       chan struct{}
}

type registration struct {
	binding Binding
	expiry  time.Time
}

type frame struct {
	payload  []byte
	sub      *subscription
	business bool
	pending  *pendingPublication
}

type wireFrame struct {
	Event   string `json:"event"`
	Channel string `json:"channel,omitempty"`
	Data    string `json:"data"`
	UserID  string `json:"user_id,omitempty"` //nolint:tagliatelle // Pusher wire name.
}

type command struct {
	Channel string          `json:"channel"`
	Event   string          `json:"event"`
	Data    json.RawMessage `json:"data"`
}

type channelCommand struct {
	Channel     string `json:"channel"`
	Auth        string `json:"auth"`
	ChannelData string `json:"channel_data"` //nolint:tagliatelle // Pusher wire name.
}

func encode(event, name, data string) []byte {
	return encodePresenceEvent(event, name, data, "")
}

func encodePresenceEvent(event, name, data, userID string) []byte {
	frame := wireFrame{Event: event, Channel: name, Data: data, UserID: userID}
	result, _ := json.Marshal(frame) //nolint:errchkjson // All fields are strings.
	return result
}

func encodeJSON(event, name string, data map[string]any) []byte {
	result, err := json.Marshal(data)
	if err != nil {
		return nil
	}
	return encode(event, name, string(result))
}

func socketID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return strconv.FormatUint(uint64(binary.BigEndian.Uint32(b[:4])), 10) + "." +
		strconv.FormatUint(uint64(binary.BigEndian.Uint32(b[4:])), 10), nil
}

func (s *Server) serveSocket(w http.ResponseWriter, r *http.Request) {
	app := s.byKey[strings.TrimPrefix(r.URL.Path, "/app/")]
	if app == nil {
		http.NotFound(w, r)
		return
	}
	if !s.reserve() {
		http.Error(w, "connection limit reached", http.StatusServiceUnavailable)
		return
	}
	defer s.done.Done()

	wsConn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.releasePending()
		return
	}
	defer func() { _ = wsConn.Close() }()
	if !supportedProtocol(r.URL.RawQuery) {
		s.releasePending()
		_ = wsConn.WriteControl(ws.CloseMessage, ws.FormatCloseMessage(closeProtocol, "unsupported protocol version"),
			time.Now().Add(writeTimeout))
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := func() {
		cancel()
		_ = wsConn.Close()
	}
	conn := s.openSocket(app, wsConn, stop)
	if conn == nil {
		return
	}

	wsConn.SetReadLimit(maxCommandBytes)
	if err := conn.extendReadDeadline(); err != nil {
		s.closeSocket(conn)
		return
	}
	wsConn.SetPongHandler(func(string) error { return conn.extendReadDeadline() })
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer stop()
		conn.writeLoop(ctx)
	}()
	if !conn.readLoop(ctx) {
		stop()
	}
	<-writerDone
	s.closeSocket(conn)
}

func supportedProtocol(rawQuery string) bool {
	supplied := false
	for param := range strings.SplitSeq(rawQuery, "&") {
		key, value, _ := strings.Cut(param, "=")
		name, err := url.QueryUnescape(key)
		if err != nil || name != "protocol" {
			continue
		}
		version, err := url.QueryUnescape(value)
		if err != nil || supplied || version != "7" {
			return false
		}
		supplied = true
	}
	return true
}

func (s *Server) reserve() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.users+s.pending >= s.cfg.MaxConnections {
		return false
	}
	s.pending++
	s.done.Add(1)
	return true
}

func (s *Server) releasePending() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending--
}

func (s *Server) openSocket(app *application, wsConn *ws.Conn, stop context.CancelFunc) *socket {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending--
	if s.closed {
		return nil
	}
	id, err := s.openSocketID()
	if err != nil || app.sockets[id] != nil {
		return nil
	}
	conn := &socket{
		server: s, app: app, id: id, ws: wsConn, stop: stop,
		wake: make(chan struct{}, 1), subs: make(map[string]*subscription), bindings: make(map[string]registration),
	}
	s.users++
	app.sockets[id] = conn
	s.enqueue(conn, frame{payload: connectionEstablishedFrame(id, s.cfg.ActivityTimeout)})
	return conn
}

// openSocketID is called under the gateway mutex. The first segment identifies
// a gateway boot for cluster control routing; standalone IDs remain random.
func (s *Server) openSocketID() (string, error) {
	if s.clusterPrefix == 0 {
		return socketID()
	}
	if _, ready := s.writerLease(); !ready || s.clusterSocket == ^uint32(0) {
		return "", ErrUnavailable
	}
	s.clusterSocket++
	return strconv.FormatUint(s.clusterPrefix, 10) + "." + strconv.FormatUint(uint64(s.clusterSocket), 10), nil
}

func (s *Server) closeSocket(conn *socket) {
	s.mu.Lock()
	defer s.mu.Unlock()
	conn.closed = true
	for _, sub := range conn.subs {
		s.remove(sub)
	}
	conn.app.queue.removed(len(conn.queue), conn.bytes)
	conn.queue = nil
	conn.bindings = nil
	delete(conn.app.sockets, conn.id)
	s.users--
}

func (c *socket) extendReadDeadline() error {
	return c.ws.SetReadDeadline(time.Now().Add(2 * c.server.cfg.ActivityTimeout))
}

// readLoop reports whether the writer owns closing the socket for retry.
func (c *socket) readLoop(ctx context.Context) (retry bool) {
	for ctx.Err() == nil {
		kind, r, err := c.ws.NextReader()
		if err != nil || kind != ws.TextMessage {
			return false
		}
		input, err := io.ReadAll(io.LimitReader(r, maxCommandBytes+1))
		if err != nil || len(input) > maxCommandBytes {
			return false
		}
		var message command
		if json.Unmarshal(input, &message) != nil {
			return false
		}
		if !c.handle(ctx, message) {
			return true
		}
		// Commands also prove liveness. A burst of subscriptions can keep
		// pongs behind authorization work in the reader.
		if err := c.extendReadDeadline(); err != nil {
			return false
		}
	}
	return false
}

func (c *socket) handle(ctx context.Context, message command) bool {
	switch message.Event {
	case "pusher:ping":
		c.reply("pusher:pong", "", "{}")
	case "pusher:subscribe", "pusher:unsubscribe":
		var params channelCommand
		err := json.Unmarshal(message.Data, &params)
		if !validChannel(params.Channel) {
			c.badSubscription("", "Invalid channel")
			return true
		}
		if err != nil {
			c.badSubscription(params.Channel, "Invalid channel")
			return true
		}
		if message.Event == "pusher:subscribe" {
			if err := c.server.subscribe(ctx, c, params); err != nil {
				if errors.Is(err, errRetrySubscription) {
					// Fence delivery before the writer sends the retry close.
					// Echo can then reconnect and request fresh grants.
					c.server.mu.Lock()
					c.requestRetry()
					c.server.mu.Unlock()
					return false
				}
				c.badSubscription(params.Channel, subscriptionRefused)
			}
			return true
		}
		c.server.mu.Lock()
		if sub := c.subs[params.Channel]; sub != nil {
			c.server.remove(sub)
		}
		c.server.mu.Unlock()
	default:
		c.clientEvent(ctx, message)
	}
	return true
}

func (c *socket) reply(kind, name, data string) {
	c.server.mu.Lock()
	defer c.server.mu.Unlock()
	c.server.enqueue(c, frame{payload: encode(kind, name, data)})
}

func (c *socket) badSubscription(name, message string) {
	c.reply(eventError, name, subscriptionErrorData(message))
}

func subscriptionErrorData(message string) string {
	return fmt.Sprintf(`{"type":"SubscriptionRefused","error":%q,"status":4300}`, message)
}

func (c *socket) closeForRetry(reason string) {
	_ = c.ws.WriteControl(ws.CloseMessage, ws.FormatCloseMessage(closeRetryLater, reason), time.Now().Add(writeTimeout))
}

// requestRetry is called with the server mutex held.
func (c *socket) requestRetry() {
	c.retry = true
	notify(c.wake)
}

func (c *socket) writeLoop(ctx context.Context) {
	ticker := time.NewTicker(c.server.cfg.ActivityTimeout)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.ws.WriteControl(ws.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				return
			}
		case <-c.wake:
			if err := c.writeFrame(c.ws); err != nil {
				if errors.Is(err, errRetrySocket) {
					c.closeForRetry("resubscribe required")
				}
				return
			}
		}
	}
}

type frameWriter interface {
	SetWriteDeadline(deadline time.Time) error
	WriteMessage(kind int, payload []byte) error
}

func (c *socket) writeFrame(w frameWriter) error {
	var prepared writeWindow
	var delivery frame
	for {
		f, window, committed := c.server.commitFrame(c, prepared)
		if committed {
			delivery = f
			break
		}
		if window.retry {
			return errRetrySocket
		}
		if window.deadline.IsZero() {
			return nil
		}
		if err := w.SetWriteDeadline(window.deadline); err != nil {
			return err
		}
		prepared = window
	}
	if delivery.sub != nil && delivery.sub.binding.Principal != "" {
		defer c.server.finishWrite(delivery.sub)
	}
	return w.WriteMessage(ws.TextMessage, delivery.payload)
}
