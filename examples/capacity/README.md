# Standalone capacity check

From the repository root, build the running server and exercise it over loopback.

```sh
go build -o /tmp/gowebsocket-capacity-server ./cmd/gowebsocket
go run ./examples/capacity -server /tmp/gowebsocket-capacity-server
go run ./examples/capacity -server /tmp/gowebsocket-capacity-server -event-policy
```

The driver opens 1,000 WebSocket connections. It subscribes 500 of them to one
protected private channel and publishes 40 events at 10 Hz. Each event has a
256-byte JSON payload. The driver verifies order and delivery of all 20,000
frames and counts authorization requests. When existing channel leases are
valid, normal publication makes zero authorization calls during the load.
Event policy mode uses four batches per event with 128 recipients per batch at most.

With all sockets still connected, the driver revokes one participant and sends
a protected event followed by a public marker. The revoked socket must receive
the marker and skip the protected event. An unaffected socket must receive
both frames. The driver times the policy denial and the receipt of the marker
from just before the change in the test policy.

The command requires a local file descriptor limit above 2,000. It reports
delivery latency, sampled peak RSS of the server process in KiB (`-1` when
unavailable) and total server user and system CPU time including setup and
shutdown. RSS is sampled once every five events. The queue endpoint adds current and peak
server queue depth in frames and bytes, excluding kernel buffers. These are local measurements
for a short profile with an in-memory allow policy over HTTP.
