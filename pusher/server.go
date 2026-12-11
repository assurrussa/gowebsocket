// Package pusher serves Pusher v7 channels over HTTP and WebSocket.
package pusher

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	ws "github.com/fasthttp/websocket"

	"github.com/assurrussa/gowebsocket/internal/origin"
)

const (
	defaultActivity         = 30 * time.Second
	defaultRefresh          = 100 * time.Millisecond
	defaultAuthorizeTimeout = 2 * time.Second
	bindingGrace            = 30 * time.Second
	batchSize               = 128
	maxAudienceSize         = 100
	maxNameBytes            = 200
	longestSocketID         = "4294967295.4294967295" // socketID formats two uint32 values.
)

var (
	// ErrUnavailable indicates that admission or authorization is temporarily unavailable.
	ErrUnavailable = errors.New("pusher: unavailable")
	// ErrUnknownSocket indicates that a binding targets a disconnected socket.
	ErrUnknownSocket = errors.New("pusher: unknown socket")
	// ErrInvalid indicates invalid protocol inputs or configuration.
	ErrInvalid = errors.New("pusher: invalid input")
)

// App defines an isolated application. Protected mode requires a trusted
// binding and the host's Authorize function for all private and presence channels.
type App struct {
	ID, Key, Secret string
	Protected       bool
	Authorize       func(context.Context, []AccessRequest) ([]AccessDecision, error)
}

// Config configures one server. Zero limits select bounded defaults.
type Config struct {
	Apps                     []App
	AllowedOrigins           []string
	AllowMissingOrigin       bool
	MaxConnections           int
	MaxChannelsPerConnection int
	MaxQueuedMessages        int
	MaxQueuedBytes           int
	MaxMessageBytes          int
	MaxEventBytes            int
	ActivityTimeout          time.Duration
	RefreshInterval          time.Duration
	AuthorizeTimeout         time.Duration
}

// AccessRequest identifies a bound subscription. A non-nil Event requests a
// decision on that particular delivery rather than the channel itself.
type AccessRequest struct {
	AppID          string `json:"appId"`
	SocketID       string `json:"socketId"`
	Channel        string `json:"channel"`
	Principal      string `json:"principal"`
	SessionRef     string `json:"sessionRef"`
	PresenceUserID string `json:"presenceUserId,omitempty"`
	MinGeneration  uint64 `json:"minGeneration"`
	Event          *Event `json:"event,omitempty"`
}

// AccessDecision grants one request for at most TTL measured from the
// caller's start time. TTL is nanoseconds in JSON. The server reserves one
// maintenance interval from a channel lease for timely presence cleanup.
// The remaining lifetime must exceed the minimum renewal delay, which is the
// smaller of the maintenance interval and 5ms. A transient per-request failure
// is Unavailable. Event and channel decisions use the same policy generation.
// A newer event decision triggers a channel renewal.
type AccessDecision struct {
	Allowed     bool          `json:"allowed"`
	Unavailable bool          `json:"unavailable,omitempty"`
	Generation  uint64        `json:"generation"`
	TTL         time.Duration `json:"ttl"`
	CheckEvent  bool          `json:"checkEvent,omitempty"`
}

// Event carries the wire event name and encoded payload.
type Event struct {
	Name string `json:"name"`
	Data string `json:"data"`
}

// Binding records a trusted Laravel channel-authorization outcome. Its
// session reference is opaque; it must not be a browser credential.
type Binding struct {
	AppID          string `json:"appId"`
	SocketID       string `json:"socketId"`
	Channel        string `json:"channel"`
	Principal      string `json:"principal"`
	SessionRef     string `json:"sessionRef"`
	Generation     uint64 `json:"generation"`
	PresenceUserID string `json:"presenceUserId,omitempty"`
}

// Invalidation pauses one principal, one session, or every protected
// subscription of an app. MinGeneration fences stale authorization responses.
type Invalidation struct {
	AppID         string `json:"appId"`
	Principal     string `json:"principal,omitempty"`
	SessionRef    string `json:"sessionRef,omitempty"`
	MinGeneration uint64 `json:"minGeneration"`
}

// Server serves the Pusher protocol. It owns all active subscriptions.
type Server struct {
	cfg                Config
	upgrader           ws.Upgrader
	mu                 sync.Mutex
	byID               map[string]*application
	byKey              map[string]*application
	users              int
	pending            int
	closed             bool
	stop               chan struct{}
	stopped            chan struct{}
	done               sync.WaitGroup
	authorization      chan struct{}
	policyPublications int
	publicationContext context.Context //nolint:containedctx // Owned by the server and canceled by Shutdown.
	cancelPublications context.CancelFunc
	// writerLease is optional and must be installed before a clustered server
	// starts accepting sockets. Its deadline caps the actual protected write.
	writerLease func() (time.Time, bool)
	// relay is an optional bounded nonblocking queue installed before serving.
	relay         func(peerPublication) (func() error, error)
	presencePeer  *peerPresenceHooks
	clusterPrefix uint64
	clusterSocket uint32
}

type application struct {
	queue           QueueStats
	settings        App
	sockets         map[string]*socket
	channels        map[string]*channel
	principals      map[string]map[*subscription]struct{}
	sessionRefs     map[string]map[*subscription]struct{}
	floor           uint64
	pendingGrants   map[*subscription]struct{}
	principalFloors map[string]uint64
	sessionFloors   map[string]uint64
	wake            chan struct{}
	maintenance     chan struct{}
	renewalSlots    chan struct{}
	renewThrough    time.Time // Latest maintenance tick eligible for ordinary renewals.
	presenceJoining map[string]*pendingPresenceView
}

type channel struct {
	subscriptions map[*socket]*subscription
	members       map[string]*presenceMember
	peerRoster    *peerPresenceView
}

type presenceMember struct {
	info  map[string]any
	count int
}

// New validates settings and starts the authorization maintenance workers.
func New(cfg Config) (*Server, error) {
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}
	matcher, err := origin.New(cfg.AllowedOrigins, cfg.AllowMissingOrigin)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	s := &Server{
		cfg: cfg, byID: make(map[string]*application), byKey: make(map[string]*application),
		stop: make(chan struct{}), stopped: make(chan struct{}), authorization: make(chan struct{}, 32),
		upgrader: ws.Upgrader{
			ReadBufferSize: 1024, WriteBufferSize: 1024, HandshakeTimeout: 5 * time.Second,
			WriteBufferPool: &sync.Pool{},
			CheckOrigin:     func(r *http.Request) bool { return matcher.Match(r.Header.Get("Origin")) },
		},
	}
	for _, app := range cfg.Apps {
		if err := s.addApp(app); err != nil {
			return nil, err
		}
	}
	s.publicationContext, s.cancelPublications = context.WithCancel(context.Background())
	for _, app := range s.byID {
		s.done.Add(1)
		go s.maintain(app)
		if app.settings.Protected {
			s.done.Add(1)
			go s.renew(app)
		}
	}
	return s, nil
}

func validateConfig(cfg *Config) error {
	if len(cfg.Apps) == 0 {
		return fmt.Errorf("%w: at least one app is required", ErrInvalid)
	}
	for limit, value := range map[*int]int{
		&cfg.MaxConnections: 10000, &cfg.MaxChannelsPerConnection: 32, &cfg.MaxQueuedMessages: 64,
		&cfg.MaxQueuedBytes: 1 << 20, &cfg.MaxEventBytes: 64 << 10, &cfg.MaxMessageBytes: 1 << 20,
	} {
		if *limit < 0 {
			return fmt.Errorf("%w: limits must be positive", ErrInvalid)
		}
		if *limit == 0 {
			*limit = value
		}
	}
	for limit, value := range map[*time.Duration]time.Duration{
		&cfg.ActivityTimeout: defaultActivity, &cfg.RefreshInterval: defaultRefresh,
		&cfg.AuthorizeTimeout: defaultAuthorizeTimeout,
	} {
		if *limit < 0 {
			return fmt.Errorf("%w: durations must be positive", ErrInvalid)
		}
		if *limit == 0 {
			*limit = value
		}
	}
	if cfg.ActivityTimeout < time.Second || cfg.MaxEventBytes >= cfg.MaxQueuedBytes {
		return fmt.Errorf("%w: activity timeout or event limit", ErrInvalid)
	}
	if cfg.AuthorizeTimeout > (math.MaxInt64-bindingGrace)/time.Duration(cfg.MaxChannelsPerConnection) {
		return fmt.Errorf("%w: channel limit and authorization timeout exceed the binding lifetime range", ErrInvalid)
	}
	controlSize := maxControlFrameSize(cfg.ActivityTimeout)
	if cfg.MaxQueuedBytes < controlSize {
		return fmt.Errorf("%w: MaxQueuedBytes must allow a %d-byte control frame", ErrInvalid, controlSize)
	}
	return nil
}

func maxControlFrameSize(activityTimeout time.Duration) int {
	// All valid channel names are ASCII and require no JSON escaping.
	longestChannel := strings.Repeat("a", maxNameBytes)
	return max(
		len(connectionEstablishedFrame(longestSocketID, activityTimeout)),
		len(encode(eventSubscribed, longestChannel, "{}")),
		len(encode(eventError, longestChannel, subscriptionErrorData(subscriptionRefused))),
	)
}

func connectionEstablishedFrame(id string, activityTimeout time.Duration) []byte {
	data := fmt.Sprintf(`{"socket_id":%q,"activity_timeout":%d}`, id, activityTimeout/time.Second)
	return encode("pusher:connection_established", "", data)
}

func (s *Server) addApp(settings App) error {
	if !validAppValue(settings.ID) || !validAppValue(settings.Key) || settings.Secret == "" || settings.Secret == settings.Key {
		return fmt.Errorf("%w: app credentials", ErrInvalid)
	}
	if s.byID[settings.ID] != nil || s.byKey[settings.Key] != nil {
		return fmt.Errorf("%w: duplicate app ID or key", ErrInvalid)
	}
	for _, app := range s.byID {
		if settings.Secret == app.settings.Secret {
			return fmt.Errorf("%w: duplicate app signing secret", ErrInvalid)
		}
		if settings.Secret == app.settings.Key || settings.Key == app.settings.Secret {
			return fmt.Errorf("%w: signing secrets must differ from public app keys", ErrInvalid)
		}
	}
	if settings.Protected && settings.Authorize == nil {
		return fmt.Errorf("%w: protected app requires an authorizer", ErrInvalid)
	}
	app := &application{
		settings: settings, sockets: make(map[string]*socket), channels: make(map[string]*channel),
		principals:      make(map[string]map[*subscription]struct{}),
		sessionRefs:     make(map[string]map[*subscription]struct{}),
		principalFloors: make(map[string]uint64), sessionFloors: make(map[string]uint64),
		wake: make(chan struct{}, 1), maintenance: make(chan struct{}, 1),
		renewalSlots: make(chan struct{}, renewalWorkers),
	}
	s.byID[settings.ID], s.byKey[settings.Key] = app, app
	return nil
}

// ServeHTTP serves WebSocket upgrades and signed event publications.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && len(r.URL.Path) > 5 && r.URL.Path[:5] == "/app/":
		s.serveSocket(w, r)
	case r.Method == http.MethodPost:
		s.servePublication(w, r)
	default:
		http.NotFound(w, r)
	}
}

// Shutdown stops admission, closes open sockets and waits for their workers.
// Application authorization providers must honor their contexts.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stop)
		s.cancelPublications()
		for _, app := range s.byID {
			for _, conn := range app.sockets {
				conn.stop()
			}
		}
		go func() {
			s.done.Wait()
			close(s.stopped)
		}()
	}
	s.mu.Unlock()
	select {
	case <-s.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
