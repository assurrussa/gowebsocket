//nolint:testpackage // Tests exercise the private strict JSON parser and listener configuration.
package gateway

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher"
	"github.com/assurrussa/gowebsocket/pusher/control"
)

func gatewayConfig(t *testing.T, addr string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gateway.json")
	cfg := `{"public":{"address":"` + addr + `"},"allowMissingOrigin":true,` +
		`"apps":[{"id":"app","key":"key","secret":"secret"}]}`
	require.NoError(t, os.WriteFile(path, []byte(cfg), 0o600))
	return path
}

type observedListener struct {
	net.Listener
	closed chan struct{}
}

func (l *observedListener) Close() error {
	err := l.Listener.Close()
	close(l.closed)
	return err
}

func TestRunReleasesListenerBeforeClosingFailedRuntime(t *testing.T) {
	t.Parallel()
	item, err := openListener(t.Context(), listenerConfig{}, "127.0.0.1:0", http.NotFoundHandler(), false)
	require.NoError(t, err)
	closed := make(chan struct{})
	item.net = &observedListener{Listener: item.net, closed: closed}
	failure := errors.New("early runtime failure")
	failed := make(chan error, 1)
	failed <- failure
	var cleaned bool
	rt := Runtime{Failed: failed, Close: func(context.Context) error {
		cleaned = true
		select {
		case <-closed:
		default:
			t.Error("listener still owned by Serve during runtime teardown")
		}
		return nil
	}}
	err = runListeners(t.Context(), rt, []*listener{item})
	require.ErrorIs(t, err, failure)
	require.NotErrorIs(t, err, net.ErrClosed)
	require.True(t, cleaned)
}

func TestRunReleasesRuntimeOnFailure(t *testing.T) {
	t.Parallel()
	const loopbackAddr = "127.0.0.1:0"
	for _, tc := range []struct {
		name, address, want            string
		missingServer, missingRegistry bool
	}{
		{name: "missing registry", address: loopbackAddr, missingRegistry: true, want: "invalid runtime"},
		{name: "missing server", address: loopbackAddr, missingServer: true, want: "invalid runtime"},
		{name: "listen failure", address: "127.0.0.1:65536", want: "listen:"},
		{name: "runtime failure", address: loopbackAddr, want: "backend stopped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := gatewayConfig(t, tc.address)
			closeErr := errors.New("close failure")
			var closed int
			err := Run(t.Context(), path, func(ctx context.Context, settings pusher.Config) (Runtime, error) {
				failed := make(chan error, 1)
				failed <- errors.New("backend stopped")
				var rt Runtime
				if !tc.missingServer {
					var err error
					rt, err = standalone(ctx, settings)
					require.NoError(t, err)
					t.Cleanup(func() {
						shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
						defer cancel()
						require.NoError(t, rt.Server.Shutdown(shutdown))
					})
					if tc.missingRegistry {
						rt.Registry = nil
					}
				}
				rt.Failed = failed
				rt.Close = func(shutdown context.Context) error {
					closed++
					if rt.Server != nil {
						event := pusher.Event{Name: "test", Data: "{}"}
						err := rt.Server.Publish(shutdown, "app", []string{"public"}, event, "")
						require.ErrorIs(t, err, pusher.ErrUnavailable)
					}
					return closeErr
				}
				return rt, nil
			})
			require.ErrorContains(t, err, tc.want)
			require.NotErrorIs(t, err, net.ErrClosed)
			require.Equal(t, 1, closed)
			require.ErrorIs(t, err, closeErr)
		})
	}
}

func TestBuildKeepsEventLimitWithinHTTPAuthorizationBudget(t *testing.T) {
	t.Parallel()
	app := appConfig{
		ID: "app", Key: "key", Secret: "secret",
		ControlToken: strings.Repeat("c", 32), AuthorizerToken: strings.Repeat("a", 32),
		AuthorizerOrigin: "http://127.0.0.1:8082",
	}
	cfg := config{Apps: []appConfig{app}, MaxEventBytes: control.MaxEventDataBytes}
	_, _, err := cfg.build()
	require.NoError(t, err)

	cfg.MaxEventBytes++
	_, _, err = cfg.build()
	require.ErrorContains(t, err, "maxEventBytes must be at most")

	cfg.Apps = []appConfig{{ID: app.ID, Key: app.Key, Secret: app.Secret}}
	_, _, err = cfg.build()
	require.NoError(t, err)
}

func TestBuildIsolatesCredentialsAcrossAppsAndRoles(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(first, second *appConfig)
	}{
		{"distinct credentials", nil},
		{"shared signing secret", func(first, second *appConfig) { second.Secret = first.Secret }},
		{"shared control token", func(first, second *appConfig) { second.ControlToken = first.ControlToken }},
		{"shared authorizer token", func(first, second *appConfig) { second.AuthorizerToken = first.AuthorizerToken }},
		{"same app service roles", func(first, _ *appConfig) { first.AuthorizerToken = first.ControlToken }},
		{"different app service roles", func(first, second *appConfig) { first.AuthorizerToken = second.ControlToken }},
		{"same app signing and service roles", func(first, _ *appConfig) { first.Secret = first.AuthorizerToken }},
		{"different app signing and service roles", func(first, second *appConfig) { first.Secret = second.ControlToken }},
		{"same app signing secret and key", func(first, _ *appConfig) { first.Secret = first.Key }},
		{"different app signing secret and key", func(first, second *appConfig) { first.Secret = second.Key }},
		{"control token matches another app key", func(first, second *appConfig) { second.Key = first.ControlToken }},
		{"authorizer token matches another app key", func(first, second *appConfig) { first.Key = second.AuthorizerToken }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			apps := []appConfig{
				{
					ID: "first", Key: "firstkey", Secret: strings.Repeat("a", 32),
					ControlToken: strings.Repeat("b", 32), AuthorizerToken: strings.Repeat("c", 32),
					AuthorizerOrigin: "http://127.0.0.1:8082",
				},
				{
					ID: "second", Key: "secondkey", Secret: strings.Repeat("d", 32),
					ControlToken: strings.Repeat("e", 32), AuthorizerToken: strings.Repeat("f", 32),
					AuthorizerOrigin: "http://127.0.0.1:8083",
				},
			}
			if tc.change != nil {
				tc.change(&apps[0], &apps[1])
			}
			gateway, controlTokens, err := (config{Apps: apps}).build()
			if tc.change != nil {
				require.Error(t, err)
				require.Nil(t, controlTokens)
				return
			}
			require.NoError(t, err)
			require.Len(t, gateway.Apps, len(apps))
			for _, app := range apps {
				require.Equal(t, app.ControlToken, controlTokens[app.ID])
			}
		})
	}
}
