package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5" //nolint:gosec // Pusher signs the body digest with HMAC-SHA256.
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"golang.org/x/crypto/nacl/secretbox"

	"github.com/assurrussa/gowebsocket/pusher"
	"github.com/assurrussa/gowebsocket/pusher/control"
)

const (
	room  = "private-room"
	vault = "private-encrypted-vault"
)

type demo struct {
	secret    string
	key       [32]byte
	revoked   sync.Map
	control   *control.Client
	publisher *http.Client
	endpoint  string
}

func (d *demo) routes(origin string, port int, tls bool, auth http.Handler) http.Handler {
	mux := http.NewServeMux()
	for route, file := range map[string]string{
		"/{$}": "index.html", "/app.js": "app.js", "/style.css": "style.css",
		"/pusher.js": "node_modules/pusher-js/dist/web/pusher-with-encryption.js",
		"/echo.js":   "node_modules/laravel-echo/dist/echo.iife.js",
	} {
		mux.HandleFunc("GET "+route, func(w http.ResponseWriter, r *http.Request) {
			http.ServeFile(w, r, file)
		})
	}
	mux.Handle(control.Prefix+"/", auth)
	mux.HandleFunc("GET /config", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"key": appKey, "host": "127.0.0.1", "port": port, "tls": tls})
	})
	// Demo identities are selectable by the visitor. A real host must use
	// its authenticated session and its own channel policy instead.
	for path, handler := range map[string]http.HandlerFunc{
		"/broadcasting/auth": d.grant, "/publish": d.publish, "/revoke": d.revoke,
	} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, 8192)
			if r.Header.Get("Origin") != origin || r.ParseForm() != nil {
				http.Error(w, "denied", http.StatusForbidden)
				return
			}
			// The host commits revocation before notifying the gateway. A lost
			// acknowledgment must leave just that operation available to retry.
			user := r.PostForm.Get("user")
			if !participant(user) || (path != "/revoke" && !d.allowed(user)) {
				http.Error(w, "denied", http.StatusForbidden)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			handler(w, r)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if "http://"+r.Host != origin {
			http.Error(w, "unknown host", http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func participant(user string) bool {
	return user == "alice" || user == "bob"
}

func (d *demo) allowed(user string) bool {
	_, revoked := d.revoked.Load(user)
	return participant(user) && !revoked
}

func (d *demo) authorize(_ context.Context, batch []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
	decisions := make([]pusher.AccessDecision, len(batch))
	for i, req := range batch {
		allowed := d.allowed(req.Principal) && (req.Channel == room || req.Channel == vault)
		decisions[i] = pusher.AccessDecision{Allowed: allowed, Generation: 1, TTL: time.Minute}
		if !allowed {
			decisions[i].Generation = 2
		}
	}
	return decisions, nil
}

func (d *demo) grant(w http.ResponseWriter, r *http.Request) {
	channel := r.PostForm.Get("channel_name")
	if channel != room && channel != vault {
		http.Error(w, "unknown channel", http.StatusForbidden)
		return
	}
	user, socket := r.PostForm.Get("user"), r.PostForm.Get("socket_id")
	err := d.control.Register(r.Context(), pusher.Binding{
		AppID: appID, Channel: channel, SocketID: socket, Principal: user, SessionRef: "demo-" + user, Generation: 1,
	})
	if err != nil {
		http.Error(w, "binding failed", http.StatusBadGateway)
		return
	}
	grant := map[string]string{"auth": appKey + ":" + d.sign(socket+":"+channel)}
	if channel == vault {
		grant["shared_secret"] = base64.StdEncoding.EncodeToString(d.key[:])
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(grant); err != nil {
		log.Printf("write channel grant: %v", err)
	}
}

func (d *demo) revoke(w http.ResponseWriter, r *http.Request) {
	user := r.PostForm.Get("user")
	d.revoked.Store(user, true)
	err := d.control.Invalidate(r.Context(), pusher.Invalidation{AppID: appID, Principal: user, MinGeneration: 2})
	if err != nil {
		http.Error(w, "invalidation failed", http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (d *demo) encrypt(data []byte, wrap bool) ([]byte, error) {
	var nonce [24]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	encode := func(raw []byte) string {
		value := base64.StdEncoding.EncodeToString(raw)
		if wrap {
			return value[:8] + "\r\n" + value[8:]
		}
		return value
	}
	return json.Marshal(map[string]string{
		"nonce": encode(nonce[:]), "ciphertext": encode(secretbox.Seal(nil, data, &nonce, &d.key)),
	})
}

func (d *demo) publish(w http.ResponseWriter, r *http.Request) {
	mode := r.PostForm.Get("mode")
	data, err := json.Marshal(map[string]string{"user": r.PostForm.Get("user"), "text": r.PostForm.Get("text")})
	if err != nil {
		http.Error(w, "invalid message", http.StatusBadRequest)
		return
	}
	channel, event := room, "Message"
	switch mode {
	case "plain":
	case "encrypted", "wrapped":
		channel = vault
		data, err = d.encrypt(data, mode == "wrapped")
		if err != nil {
			http.Error(w, "encryption failed", http.StatusInternalServerError)
			return
		}
	case "marker":
		channel, event = "status", "Marker"
	case "plaintext-probe":
		// The browser test expects the gateway to reject this publication.
		channel = vault
	default:
		http.Error(w, "unknown message mode", http.StatusBadRequest)
		return
	}
	body, err := json.Marshal(map[string]string{
		"name": event, "channel": channel, "data": string(data), "socket_id": r.PostForm.Get("socket_id"),
	})
	if err != nil {
		http.Error(w, "invalid publication", http.StatusInternalServerError)
		return
	}
	status, err := d.send(r.Context(), body)
	if err != nil {
		http.Error(w, "publication failed", http.StatusBadGateway)
		return
	}
	// A malformed host request can also return 400. Only a completed
	// round trip carries the gateway's own response status.
	w.Header().Set("X-Gateway-Status", strconv.Itoa(status))
	if status == http.StatusOK {
		status = http.StatusNoContent
	}
	w.WriteHeader(status)
}

func (d *demo) sign(value string) string {
	mac := hmac.New(sha256.New, []byte(d.secret))
	_, _ = io.WriteString(mac, value)
	return hex.EncodeToString(mac.Sum(nil))
}

func (d *demo) send(ctx context.Context, body []byte) (int, error) {
	const path = "/apps/" + appID + "/events"
	digest := md5.Sum(body) //nolint:gosec // Required field in the signed Pusher request.
	params := url.Values{
		"auth_key": {appKey}, "auth_version": {"1.0"}, "body_md5": {hex.EncodeToString(digest[:])},
		"auth_timestamp": {strconv.FormatInt(time.Now().Unix(), 10)},
	}
	params.Set("auth_signature", d.sign("POST\n"+path+"\n"+params.Encode()))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.endpoint+path+"?"+params.Encode(), bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := d.publisher.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	_, err = io.Copy(io.Discard, res.Body)
	return res.StatusCode, err
}
