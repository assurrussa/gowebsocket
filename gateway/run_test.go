//nolint:testpackage // Tests exercise the private strict JSON parser and listener configuration.
package gateway

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/assurrussa/gowebsocket/pusher/control"
)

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
