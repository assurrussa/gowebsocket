# Echo room

Run the demo from the repository root with Go 1.27, Node.js 24 and npm.

```sh
make echo
```

Open the printed loopback URL as Alice. Choose **Open Bob’s tab** and start
typing. Bob sees a typing hint and receives the message when you send it.
Switch on **Encrypt payload** to use a second, encrypted channel. Select
**Guest** to see the private channel denials. **Revoke my access** withdraws
that demo user's grants until the demo restarts. The public channel stays
connected. If the host cannot confirm the result, sending is disabled.
Use **Retry revocation** to repeat the notification to the gateway.
Stop the demo with Ctrl+C.

The command builds the Go host and standalone gateway, installs pinned
browser packages in a temporary directory and starts both processes on
loopback. The interactive page uses HTTP and WS. No database, Flint, Redis
or external Pusher account is required.

## Browser check

```sh
make test-echo
```

This check also requires OpenSSL with `-addext`. Playwright 1.61.1 installs its
Chromium headless shell if needed. A short-lived certificate covers the
gateway's WSS listener and signed HTTPS publications. Chromium trusts the
test key using its public key fingerprint. The host and control endpoints
stay on loopback HTTP.

The check uses Laravel Echo 2.6.3 and the encryption build of pusher-js 8.6.0.
It exercises private delivery, sender exclusion, whisper, guest denial,
Secretbox decryption with and without Base64 line breaks, plaintext rejection,
automatic resubscription and revocation, including a lost acknowledgment.
After revocation a second recipient still gets the private messages. A public
marker reaches the original socket. On reconnect the revoked user keeps
public access and sees both private grants denied.

To run either command against a published gateway, pass a complete version
or Go pseudo-version. The host still builds from this checkout.

```sh
version=$(go list -m -f '{{.Version}}' github.com/assurrussa/gowebsocket@"$GATEWAY_SHA")
test -n "$version" && GOWEBSOCKET_VERSION="$version" make test-echo
```

Set `GATEWAY_SHA` to a commit available through the public Go proxy. The
runner installs the gateway with an empty module and build cache, disables
workspaces and checks its embedded version and absence of replacements.

## Host responsibilities

The Go host signs messages, registers protected subscriptions, evaluates
current permissions and encrypts payloads before publication. The gateway
receives the encrypted envelope. Only the host and authorized browsers
handle the channel key. The typing hint travels on the ordinary private
channel. Messages have no history or replay.

This example lets visitors select a simulated identity. Keep it on loopback.
In an application, derive identity from the host's authenticated session and
enforce its channel policy. See the [standalone configuration](../../cmd/gowebsocket)
for the Laravel Go and Flint settings.
