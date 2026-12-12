// Package gateway runs the standalone or opt-in clustered Pusher gateway.
package gateway

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/assurrussa/gowebsocket/pusher"
	"github.com/assurrussa/gowebsocket/pusher/control"
)

const (
	maxConfigBytes     = 1 << 20
	defaultPublicAddr  = "127.0.0.1:8080"
	defaultServiceAddr = "127.0.0.1:8081"
	shutdownTimeout    = 10 * time.Second
)

type config struct {
	Public             listenerConfig `json:"public"`
	Control            listenerConfig `json:"control"`
	AllowedOrigins     []string       `json:"allowedOrigins"`
	AllowMissingOrigin bool           `json:"allowMissingOrigin"`
	MaxConnections     int            `json:"maxConnections"`
	MaxChannels        int            `json:"maxChannelsPerConnection"`
	MaxQueuedMessages  int            `json:"maxQueuedMessages"`
	MaxQueuedBytes     int            `json:"maxQueuedBytes"`
	MaxMessageBytes    int            `json:"maxMessageBytes"`
	MaxEventBytes      int            `json:"maxEventBytes"`
	Apps               []appConfig    `json:"apps"`
}

type listenerConfig struct {
	Address  string `json:"address"`
	CertFile string `json:"certFile"`
	KeyFile  string `json:"keyFile"`
}

type appConfig struct {
	ID               string `json:"id"`
	Key              string `json:"key"`
	Secret           string `json:"secret"`
	ControlToken     string `json:"controlToken"`
	AuthorizerOrigin string `json:"authorizerOrigin"`
	AuthorizerToken  string `json:"authorizerToken"`
}

// Runtime adapts an optional gateway backend. Auxiliary resources survive
// until listeners stop and socket writes have drained.
type Runtime struct {
	Server   *pusher.Server
	Registry control.Registry
	Failed   <-chan error
	Close    func(context.Context) error
}

type Builder func(context.Context, pusher.Config) (Runtime, error)

// Run serves the same public and private configuration for standalone and
// clustered builds. Nil build selects the original standalone behavior.
func Run(ctx context.Context, path string, build Builder) error {
	cfg, err := loadConfig(path)
	if err != nil {
		return err
	}
	serverConfig, tokens, err := cfg.build()
	if err != nil {
		return err
	}
	if build == nil {
		build = standalone
	}
	runner, err := build(ctx, serverConfig)
	if err != nil {
		return err
	}
	var listeners []*listener
	if runner.Server == nil || runner.Registry == nil {
		err = errors.New("gowebsocket: invalid runtime")
	} else {
		listeners, err = cfg.listen(ctx, runner.Server, runner.Registry, tokens)
	}
	if err != nil {
		// A failed setup can leave the public listener open before Serve
		// takes ownership. Running HTTP servers close their own listeners.
		for _, item := range listeners {
			err = errors.Join(err, item.net.Close())
		}
		listeners = nil
	}
	return errors.Join(err, runListeners(ctx, runner, listeners))
}

// An empty listener set still needs to release a partially built runtime.
func runListeners(ctx context.Context, runner Runtime, listeners []*listener) error {
	var serving sync.WaitGroup
	var err error
	if len(listeners) > 0 {
		err = serve(ctx, listeners, runner.Failed, &serving)
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if runner.Server != nil {
		err = errors.Join(err, runner.Server.Shutdown(shutdown))
	}
	for _, item := range listeners {
		err = errors.Join(err, item.http.Shutdown(shutdown))
	}
	// Shutdown only waits for listeners already registered with net/http.
	// An early cancellation or backend failure can race the start of Serve.
	serving.Wait()
	if runner.Close != nil {
		err = errors.Join(err, runner.Close(shutdown))
	}
	return err
}

func standalone(_ context.Context, cfg pusher.Config) (Runtime, error) {
	server, err := pusher.New(cfg) //nolint:contextcheck // Gateway owns the server lifecycle and shuts it down explicitly.
	return Runtime{Server: server, Registry: server}, err
}

func loadConfig(path string) (config, error) {
	if path == "" {
		return config{}, errors.New("gowebsocket: -config is required")
	}
	file, err := os.Open(path)
	if err != nil {
		return config{}, fmt.Errorf("open gateway configuration: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxConfigBytes+1))
	if err != nil {
		return config{}, fmt.Errorf("read gateway configuration: %w", err)
	}
	if len(data) > maxConfigBytes {
		return config{}, errors.New("gowebsocket: configuration too large")
	}
	var cfg config
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return config{}, errors.New("gowebsocket: invalid JSON configuration")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return config{}, errors.New("gowebsocket: unexpected trailing JSON")
	}
	return cfg, nil
}

func (cfg config) build() (pusher.Config, map[string]string, error) {
	if err := validateCredentials(cfg.Apps); err != nil {
		return pusher.Config{}, nil, err
	}
	server := pusher.Config{
		AllowedOrigins: cfg.AllowedOrigins, AllowMissingOrigin: cfg.AllowMissingOrigin,
		MaxConnections: cfg.MaxConnections, MaxChannelsPerConnection: cfg.MaxChannels,
		MaxQueuedMessages: cfg.MaxQueuedMessages, MaxQueuedBytes: cfg.MaxQueuedBytes,
		MaxMessageBytes: cfg.MaxMessageBytes, MaxEventBytes: cfg.MaxEventBytes,
		Apps: make([]pusher.App, 0, len(cfg.Apps)),
	}
	tokens := make(map[string]string)
	for _, setting := range cfg.Apps {
		app, err := setting.build()
		if err != nil {
			return pusher.Config{}, nil, err
		}
		if app.Protected {
			tokens[app.ID] = setting.ControlToken
		}
		server.Apps = append(server.Apps, app)
	}
	if len(tokens) > 0 && cfg.MaxEventBytes > control.MaxEventDataBytes {
		return pusher.Config{}, nil, fmt.Errorf(
			"gowebsocket: maxEventBytes must be at most %d with HTTP authorization", control.MaxEventDataBytes,
		)
	}
	return server, tokens, nil
}

func validateCredentials(apps []appConfig) error {
	keys := make(map[string]struct{}, len(apps))
	for _, app := range apps {
		if app.Key != "" {
			keys[app.Key] = struct{}{}
		}
	}
	secrets := make(map[string]struct{}, len(apps))
	for _, app := range apps {
		for _, secret := range []string{app.Secret, app.ControlToken, app.AuthorizerToken} {
			if secret == "" {
				continue
			}
			if _, exists := keys[secret]; exists {
				return errors.New("gowebsocket: signing secrets and service tokens must differ from all public app keys")
			}
			if _, exists := secrets[secret]; exists {
				return errors.New("gowebsocket: signing secrets and service tokens must be unique across all apps and roles")
			}
			secrets[secret] = struct{}{}
		}
	}
	return nil
}

func (settings appConfig) build() (pusher.App, error) {
	app := pusher.App{ID: settings.ID, Key: settings.Key, Secret: settings.Secret}
	if settings.ControlToken == "" && settings.AuthorizerOrigin == "" && settings.AuthorizerToken == "" {
		return app, nil
	}
	if settings.ControlToken == "" || settings.AuthorizerOrigin == "" || settings.AuthorizerToken == "" {
		return pusher.App{}, errors.New("gowebsocket: each protected app requires controlToken, authorizerOrigin and authorizerToken")
	}
	client, err := control.NewClient(settings.AuthorizerOrigin, settings.ID, settings.AuthorizerToken)
	if err != nil {
		return pusher.App{}, err
	}
	app.Protected = true
	app.Authorize = client.Authorize
	return app, nil
}

func (cfg config) listen(
	ctx context.Context, ws *pusher.Server, registry control.Registry, tokens map[string]string,
) ([]*listener, error) {
	public, err := openListener(ctx, cfg.Public, defaultPublicAddr, ws, false)
	if err != nil {
		return nil, err
	}
	listeners := []*listener{public}
	if len(tokens) != 0 {
		controlHandler, err := control.NewRegistryHandler(registry, tokens)
		if err != nil {
			return listeners, err
		}
		private, err := openListener(ctx, cfg.Control, defaultServiceAddr, controlHandler, true)
		if err != nil {
			return listeners, err
		}
		listeners = append(listeners, private)
	}
	return listeners, nil
}

type listener struct {
	http *http.Server
	net  net.Listener
}

func openListener(
	ctx context.Context, cfg listenerConfig, defaultAddr string, handler http.Handler, private bool,
) (*listener, error) {
	addr := cfg.Address
	if addr == "" {
		addr = defaultAddr
	}
	var tlsConfig *tls.Config
	if cfg.CertFile != "" || cfg.KeyFile != "" {
		var err error
		tlsConfig, err = cfg.tls()
		if err != nil {
			return nil, err
		}
	}
	if private && tlsConfig == nil && !loopback(addr) {
		return nil, errors.New("gowebsocket: non-loopback control listeners require TLS")
	}
	var listenerConfig net.ListenConfig
	ln, err := listenerConfig.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	return &listener{
		net: ln,
		http: &http.Server{
			Addr: ln.Addr().String(), Handler: handler, TLSConfig: tlsConfig,
			ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
			WriteTimeout: 10 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
		},
	}, nil
}

func (cfg listenerConfig) tls() (*tls.Config, error) {
	if cfg.CertFile == "" || cfg.KeyFile == "" {
		return nil, errors.New("gowebsocket: TLS requires both certFile and keyFile")
	}
	cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load listener TLS certificate: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
}

func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	ip, _ := netip.ParseAddr(host)
	return err == nil && (host == "localhost" || ip.Unmap().IsLoopback())
}

func serve(ctx context.Context, listeners []*listener, failed <-chan error, serving *sync.WaitGroup) error {
	stopped := make(chan error, len(listeners))
	for _, item := range listeners {
		slog.Info("gowebsocket listening", "address", item.net.Addr().String(), "tls", item.http.TLSConfig != nil)
		serving.Go(func() {
			if item.http.TLSConfig != nil {
				stopped <- item.http.ServeTLS(item.net, "", "")
				return
			}
			stopped <- item.http.Serve(item.net)
		})
	}
	select {
	case <-ctx.Done():
		return nil
	case err := <-failed:
		return err
	case err := <-stopped:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
