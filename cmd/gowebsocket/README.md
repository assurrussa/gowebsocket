# Run the Pusher server separately

Run `go run ./cmd/gowebsocket -config /path/to/gowebsocket.json`. Keep the
configuration file private. The command supports more than one application,
with independent keys, signing secrets and service credentials. Every signing
secret and service token must be unique across all applications and roles and
must differ from every public application key.

```json
{
  "public": {"address": "127.0.0.1:8080"},
  "allowedOrigins": ["https://app.example.com"],
  "apps": [
    {
      "id": "my-app",
      "key": "public-key-from-the-app-config",
      "secret": "replace-with-the-matching-pusher-secret"
    }
  ]
}
```

For Laravel Go set `BROADCAST_CONNECTION=reverb`,
`REVERB_SCHEME`/`REVERB_HOST`/`REVERB_PORT` to the public listener or
its reverse proxy, and match `REVERB_APP_ID`, `REVERB_APP_KEY` and
`REVERB_APP_SECRET` to the configured app. Point Echo at the same public server,
using the browser's reachable hostname and the public key. Each browser origin
must be permitted by `allowedOrigins`. The server supports non-browser
connections without an Origin header when `allowMissingOrigin` is enabled.

## Connect a host that can revoke protected subscriptions

Add `controlToken`, `authorizerOrigin`, and `authorizerToken` to the app
entry. Use independently generated service tokens of 32–256 printable ASCII
characters. The host uses the control token when it registers bindings or
invalidates permissions. The WebSocket server calls the host's authorizer using
the authorizer token. These tokens are server credentials.

Configure the private listener with `control.address`. It defaults to
`127.0.0.1:8081` when a protected app is configured. For any non-loopback
control address, set `control.certFile` and `control.keyFile`. Use these same
fields under `public` when the public listener terminates TLS directly. Keep
the service listener reachable only from authorized application instances.
The authorizer origin accepts HTTPS or loopback HTTP.
With HTTP authorization enabled, `maxEventBytes` can be at most 174762 bytes.
This leaves room in the 2 MiB authorization request for a full recipient batch
and JSON escaping.

Use the Go package `pusher/control` to serve or call the service endpoints.
The existing Laravel channel authorization response is still sent to Echo
after a protected binding is registered.

### Flint Starter on loopback

Run the existing command with its private configuration in a separate process.
For the independent Starter, set the following on the web process.

```dotenv
FLINT_REALTIME=true
FLINT_UPLOAD_REALTIME_EXTERNAL=true
BROADCAST_CONNECTION=reverb
REVERB_APP_ID=starter
REVERB_APP_KEY=starter-live
REVERB_HOST=127.0.0.1
REVERB_PORT=8080
REVERB_SCHEME=http
FLINT_UPLOAD_REALTIME_CONTROL_URL=http://127.0.0.1:8081
```

Set `REVERB_APP_SECRET`, `FLINT_UPLOAD_REALTIME_CONTROL_TOKEN` and
`FLINT_UPLOAD_REALTIME_AUTH_TOKEN` privately to the gateway app's `secret`,
`controlToken` and `authorizerToken`, respectively. Allow the Starter origin
and set `authorizerOrigin` to that same origin. Use a different port for
the Starter itself. The browser and publisher must both reach the public
listener. Use HTTPS and WSS outside loopback.

### Service endpoints

| Request | Target | Caller |
| --- | --- | --- |
| `POST /_gowebsocket/v1/apps/{appID}/bindings` | Control listener | Host |
| `POST /_gowebsocket/v1/apps/{appID}/invalidations` | Control listener | Host |
| `GET /_gowebsocket/v1/apps/{appID}/queue` | Control listener | Host |
| `POST /_gowebsocket/v1/apps/{appID}/authorize` | Host's authorizer | WebSocket server |

The queue endpoint reports current queued frames and bytes for the selected
app and their high-water marks since process start. It excludes in-flight
writes and kernel buffers.

An invalidation pauses the affected subscriptions immediately. The control
response can wait for an affected socket write already in progress.
The Go control client allows up to five seconds for this operation.
