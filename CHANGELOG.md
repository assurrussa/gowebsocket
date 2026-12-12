# Changelog

## v0.5.0 (2026-12-12)

- Relay Echo whispers between authorized private and presence subscribers.
  The sender is excluded. Recipient checks can run while the sender answers
  ping. Each socket has a limit of ten client events per one-second window.
- Support `private-encrypted-` channels. The host owns encryption and key
  distribution. The gateway validates the Secretbox envelope and normalizes
  Base64 before policy checks and delivery so Echo can decode wrapped values.
- Add a [two-tab Echo example](examples/echo) and a Playwright check for
  WSS, delivery, reconnection and live revocation.
- Expose the existing standalone runner through `gateway.Run` and add
  optional `pusher.NewCluster` transport hooks. Release partially initialized
  runtime resources on setup failure. The default command stays process-local.
  The Redis integration has its own module and release cycle.

## v0.4.0 (2026-12-04)

Added the embeddable Pusher v7 gateway and standalone command for Laravel
Echo and Reverb publishers. The gateway supports public, private and presence
channels, signed HTTP publication, and an optional host authorization service
for expiring and revoking protected subscriptions. See the
[supported profile](README.md#laravel-echo-and-pusher-channels).

Keep newly published events eligible for per-event authorization while the
gateway confirms a newer channel grant. Delivery waits for that grant, checks
the event, and preserves publication order when both checks succeed.

Removed the test-only `github.com/assurrussa/gologger` dependency by using the
standard-library slog discard handler in historical handler tests. The public
logger interface and runtime logging behavior are unchanged.

## v0.3.0 (2026-10-03)

Added `HTTPHandler.ServeHTTP` for standard-library `net/http` routers and
`WithNetHTTPUserIDExtractor` for explicit, verified identity before upgrade.
The Fiber API remains compatible. Both adapters share bounded connection
admission, pumps, processing, statistics and shutdown. Missing or invalid
net/http identity, including extractor panics, returns HTTP 401 before upgrade.
Only the resolved user ID is carried into the connection context.

Added a runnable loopback-only `examples/nethttp` JSON echo demo with a browser
client, exact Origin allowlist, demo session, HTTP timeouts and signal shutdown.
Documented explicit WebSocket shutdown because `http.Server.Shutdown` does not
close or wait for hijacked sockets. See [migration notes](docs/MIGRATION.md).

## v0.2.0 (2026-09-30)

Bounded messages, decoded payloads, outbound writes, subscriber mailboxes and
worker queues. Fixed shutdown admission races, stale subscriber registries and
reader/writer teardown. Added context identity before upgrade, validation and
panic containment on input/callback boundaries. Replaced observer history with
owned JSON snapshots and made cancellation/ordering/overflow contracts explicit.

Added plain JSON wire mode as default and opt-in v1 envelopes, with legacy base64
mode available via WithWireFormat(handlers.LegacyBase64). Kept the legacy UUID extraction helper,
upgraded origin matching and preserved handshake status codes. Removed Conn pooling and retained
Fiber request metadata; added resource Stats and defined ownership of processors.

Added deterministic regression/integration tests, fuzz targets, benchmarks,
runnable example, consumer smoke checks and release documentation. See
[the migration guide](docs/MIGRATION.md) for intentional behavioral changes.
