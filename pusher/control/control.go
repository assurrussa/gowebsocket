// Package control implements the authenticated host-to-WebSocket service API
// for protected Pusher channels.
package control

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/assurrussa/gowebsocket/pusher"
)

const (
	// Prefix is the base path of the versioned control and authorizer HTTP API.
	Prefix = "/_gowebsocket/v1"
	// MaxBatch is the maximum number of subscription checks in one request.
	MaxBatch = 128
	// MaxEventDataBytes is a safe Pusher MaxEventBytes when using HTTP authorization.
	// Reserve half the request for the largest gateway batch envelope. JSON can
	// expand each byte of event data to six bytes.
	MaxEventDataBytes = maxRequestBytes / 2 / 6

	maxRequestBytes  = 2 << 20
	maxResponseBytes = 64 << 10
	tokenMinLength   = 32
	tokenMaxLength   = 256
	applicationBytes = 128
	requestTimeout   = 2 * time.Second
)

const (
	bindings      = "bindings"
	invalidations = "invalidations"
	authorize     = "authorize"
	queueStats    = "queue"
)

var errInvalidBatch = errors.New("control: invalid authorization batch")

// Registry receives subscription bindings and invalidations issued by the host.
type Registry interface {
	Register(binding pusher.Binding) error
	Invalidate(invalidation pusher.Invalidation) error
}

// Authorizer evaluates a batch in order, returning one decision for each input.
type Authorizer func(context.Context, []pusher.AccessRequest) ([]pusher.AccessDecision, error)

type authorizationBatch struct {
	Requests []pusher.AccessRequest `json:"requests"`
	Event    *pusher.Event          `json:"event,omitempty"`
}

func splitBatch(appID string, requests []pusher.AccessRequest) (authorizationBatch, error) {
	if len(requests) == 0 || len(requests) > MaxBatch {
		return authorizationBatch{}, errInvalidBatch
	}
	event := requests[0].Event
	batch := authorizationBatch{Requests: make([]pusher.AccessRequest, len(requests)), Event: event}
	for i, request := range requests {
		if request.AppID != appID || !sameEvent(event, request.Event) {
			return authorizationBatch{}, errInvalidBatch
		}
		request.Event = nil
		batch.Requests[i] = request
	}
	return batch, nil
}

func sameEvent(left, right *pusher.Event) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.Name == right.Name && left.Data == right.Data
}

func (b authorizationBatch) forApp(appID string) ([]pusher.AccessRequest, error) {
	if len(b.Requests) == 0 || len(b.Requests) > MaxBatch {
		return nil, errInvalidBatch
	}

	for i := range b.Requests {
		if b.Requests[i].AppID != appID || b.Requests[i].Event != nil {
			return nil, errInvalidBatch
		}
		if b.Event != nil {
			event := *b.Event
			b.Requests[i].Event = &event
		}
	}
	return b.Requests, nil
}

// NewRegistryHandler serves binding and invalidation requests. Configure
// one independent token for each application. Mount this handler on a private
// listener. The application credentials used by Echo are separate.
func NewRegistryHandler(registry Registry, tokens map[string]string) (http.Handler, error) {
	if registry == nil || len(tokens) == 0 {
		return nil, errors.New("control: registry and credentials are required")
	}
	keys := make(tokenMap, len(tokens))
	for appID, token := range tokens {
		if err := keys.add(appID, token); err != nil {
			return nil, err
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc(route(bindings), registryOperation(keys, registry.Register, func(v pusher.Binding) string { return v.AppID }))
	mux.HandleFunc(route(invalidations), registryOperation(keys, registry.Invalidate, func(v pusher.Invalidation) string {
		return v.AppID
	}))
	if stats, ok := registry.(interface {
		QueueStats(appID string) (pusher.QueueStats, bool)
	}); ok {
		mux.HandleFunc("GET "+Prefix+"/apps/{appID}/"+queueStats, func(w http.ResponseWriter, r *http.Request) {
			appID := r.PathValue("appID")
			if !keys.authorized(w, r, appID) {
				return
			}
			queue, ok := stats.QueueStats(appID)
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(queue) // Counters are always JSON encodable.
		})
	}
	return mux, nil
}

func registryOperation[T any](keys tokenMap, apply func(T) error, appOf func(T) string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		appID := r.PathValue("appID")
		if !keys.authorized(w, r, appID) {
			return
		}
		var body T
		if !readRequest(w, r, &body) {
			return
		}
		if appOf(body) != appID {
			http.Error(w, "application mismatch", http.StatusBadRequest)
			return
		}
		if err := apply(body); err != nil {
			http.Error(w, "request rejected", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// NewAuthorizationHandler serves the host's authorization decisions for one
// application. Give callbacks a transport timeout and require them to honor it.
func NewAuthorizationHandler(appID, token string, check Authorizer) (http.Handler, error) {
	if check == nil {
		return nil, errors.New("control: authorizer is required")
	}
	keys := make(tokenMap, 1)
	if err := keys.add(appID, token); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc(route(authorize), func(w http.ResponseWriter, r *http.Request) {
		if !keys.authorized(w, r, r.PathValue("appID")) {
			return
		}
		var body authorizationBatch
		if !readRequest(w, r, &body) {
			return
		}
		requests, err := body.forApp(appID)
		if err != nil {
			http.Error(w, "invalid authorization batch", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		decisions, err := check(ctx, requests)
		if err != nil || ctx.Err() != nil || len(decisions) != len(requests) {
			http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
			return
		}
		payload, err := json.Marshal(decisions)
		if err != nil || len(payload) > maxResponseBytes {
			http.Error(w, "authorization unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload) // A disconnected caller has no decision to cache.
	})
	return mux, nil
}

func route(operation string) string { return "POST " + Prefix + "/apps/{appID}/" + operation }

type tokenMap map[string][sha256.Size]byte

func (m tokenMap) add(appID, token string) error {
	if !validApplication(appID) || !validToken(token) {
		return errors.New("control: valid app ID and bearer token of 32–256 printable ASCII bytes are required")
	}
	hash := sha256.Sum256([]byte(token))
	for _, existing := range m {
		if subtle.ConstantTimeCompare(existing[:], hash[:]) == 1 {
			return errors.New("control: each application requires a distinct bearer token")
		}
	}
	m[appID] = hash
	return nil
}

func (m tokenMap) authorized(w http.ResponseWriter, r *http.Request, appID string) bool {
	values := r.Header.Values("Authorization")
	if len(values) == 1 {
		token, isBearer := strings.CutPrefix(values[0], "Bearer ")
		expected, exists := m[appID]
		if isBearer && exists && validToken(token) {
			got := sha256.Sum256([]byte(token))
			if subtle.ConstantTimeCompare(got[:], expected[:]) == 1 {
				return true
			}
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "unauthorized", http.StatusUnauthorized)
	return false
}

func validToken(token string) bool {
	if len(token) < tokenMinLength || len(token) > tokenMaxLength {
		return false
	}
	for i := range len(token) {
		if token[i] < '!' || token[i] > '~' {
			return false
		}
	}
	return true
}

func validApplication(appID string) bool {
	if len(appID) == 0 || len(appID) > applicationBytes {
		return false
	}
	for _, c := range appID {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

func readRequest(w http.ResponseWriter, r *http.Request, body any) bool {
	err := decode(http.MaxBytesReader(w, r.Body, maxRequestBytes), body)
	if err == nil {
		return true
	}
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return false
	}
	http.Error(w, "invalid request", http.StatusBadRequest)
	return false
}

func decode(reader io.Reader, target any) error {
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode control JSON: %w", err)
	}
	var trailing json.RawMessage
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("control: unexpected trailing JSON")
		}
		return fmt.Errorf("decode trailing control JSON: %w", err)
	}
	return nil
}
