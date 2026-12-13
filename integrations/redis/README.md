# Optional Redis gateway

This optional Go module uses the existing standalone gateway JSON
configuration. Its versions are independent of the root GoWebSocket module:
Redis module tags use the `integrations/redis/vX.Y.Z` prefix. The root
`v0.5.0` tag is not a Redis module release.

To install a published Redis module version, substitute its version (without
the tag prefix) for `vX.Y.Z`. Use a separate binary directory: the plain and
Redis-enabled commands both install a binary named `gowebsocket`.

```sh
redis_bin="$HOME/.local/bin/gowebsocket-redis"
GOBIN="$redis_bin" go install github.com/assurrussa/gowebsocket/integrations/redis/cmd/gowebsocket@vX.Y.Z
# Set GOWEBSOCKET_REDIS_URL using the host's secret manager.
"$redis_bin/gowebsocket" -config /etc/gowebsocket/gateway.json -redis-namespace my-gateway
```

To build a release candidate from a checkout instead:

```sh
cd integrations/redis
go build -o /tmp/gowebsocket-redis ./cmd/gowebsocket
# Set GOWEBSOCKET_REDIS_URL using the host's secret manager.
/tmp/gowebsocket-redis -config /etc/gowebsocket/gateway.json -redis-namespace my-gateway
```

All nodes use the same Redis namespace and app/auth policy configuration.
Use the same Laravel and Echo setup; the public load balancer can direct
clients to either node, and the existing private control endpoint can route
registration to the socket's owner. Both endpoints retain their existing
authentication controls. The normal standalone command does not use Redis.

Use a dedicated private Redis primary with TLS, restrictive ACLs, and a
no-eviction policy. This version does not support multi-primary or
automatic promotion of a Redis replica, restored snapshots, or rolling
back a Redis primary under live gateways. Stop all gateways before
recovering onto a different or restored Redis instance. Give each
environment its own namespace. Data-plane and coordination state is
trusted infrastructure, not a public client interface.

An empty or missing topology starts a 21-second quarantine before
new nodes can serve. On loss of Redis, stop serving, fence protected
writes and restart with fresh connections; a control call with missing
peer acknowledgments returns an error rather than success. The host's
authorizer must enforce current authorization on each node; a
revocation is not a substitute for committing the host policy change.
The gateway snapshots presence by distinct user, holds a lease per
socket, and removes orphaned entries as their leases expire. Presence
notifications are advisory; a join invalidated while being completed may
appear briefly until its lease is removed. Reconnect rebuilds the roster
from the authoritative current view.

Publications and client whispers are live only. Acceptance means the
origin queued the bounded relay packet, not that every peer or socket
received it. Capacity or oversized packets at origin are rejected. There
is no replay, offline delivery, or exactly-once delivery. Keep application
messages durable at the host if they must survive disconnects. Test
capacity for your workload; the suite exercises two gateways, not
production throughput.

## Verification

```sh
GOWORK=off GOWEBSOCKET_TEST_REDIS_SERVER=/path/to/redis-server go test -race -count=5 ./...
```

Each integration test starts an isolated loopback Redis process with
persistence disabled. The two-gateway suite distinguishes graceful node
loss and client reconnect from shared Redis loss and a fenced control
plane.
