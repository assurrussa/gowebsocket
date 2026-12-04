//nolint:testpackage // Anchor the verifier to the published protocol vector without a public test API.
package pusher

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOfficialPusherHTTPVector(t *testing.T) {
	t.Parallel()
	// https://pusher.com/docs/channels/library_auth_reference/rest-api/#worked-authentication-example
	body := []byte(`{"name":"foo","channels":["project-3"],"data":"{\"some\":\"data\"}"}`)
	app := App{ID: "3", Key: "278d425bdf160c739803", Secret: "7ad3773142a6692b25b8"} //nolint:gosec // Public specification example.
	query := url.Values{
		"auth_key": {app.Key}, "auth_timestamp": {"1353088179"}, "auth_version": {"1.0"},
		"body_md5":       {"ec365a775a4cd0599faeb73354201b6f"},
		"auth_signature": {"da454824c97ba181a32ccc17a72625ba02771f50b50e1e7430e47a1f3f457e6c"},
	}
	const signedAt = 1353088179
	require.True(t, verifyPublication(app, query, "/apps/3/events", body, signedAt))
	require.True(t, verifyPublication(app, query, "/apps/3/events", body, signedAt+600))
	require.False(t, verifyPublication(app, query, "/apps/3/events", body, signedAt+601))
}
