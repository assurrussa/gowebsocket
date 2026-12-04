// Command capacity exercises the standalone server on loopback using separate
// HTTP authorizer and WebSocket client connections.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5" //nolint:gosec // Pusher authenticates this checksum by HMAC-SHA256.
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	ws "github.com/fasthttp/websocket"

	"github.com/assurrussa/gowebsocket/pusher"
	"github.com/assurrussa/gowebsocket/pusher/control"
)

const (
	connections     = 1000
	recipients      = 500
	publishInterval = 100 * time.Millisecond
	payloadSize     = 256
	appID           = "capacity"
	appKey          = "capacity-app"
	appSecret       = "loopback-capacity-fixture-only"
	controlToken    = "loopback-capacity-control-token-only"
	authorizerToken = "loopback-capacity-authorizer-token-only"
	channel         = "private-capacity"
	probeChannel    = "capacity-probe"
	eventName       = "capacity.sample"
	dataKey         = "data"
	channelKey      = "channel"
)

func main() {
	binary := flag.String("server", "", "path to the built gowebsocket command")
	events := flag.Int("events", 40, "number of publications at 10 Hz")
	eventPolicy := flag.Bool("event-policy", false, "authorize each publication in batches")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	err := run(ctx, *binary, *events, *eventPolicy)
	cancel()
	if err != nil {
		slog.Error("capacity check failed", "error", err)
		os.Exit(1)
	}
}

type counters struct {
	leases, eventBatches atomic.Int64
	revoked              atomic.Bool
	denied               chan time.Time
}

func (c *counters) authorize(eventPolicy bool) control.Authorizer {
	return func(_ context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
		if requests[0].Event == nil {
			c.leases.Add(1)
		} else {
			c.eventBatches.Add(1)
		}
		decisions := make([]pusher.AccessDecision, len(requests))
		for i, request := range requests {
			decision := pusher.AccessDecision{Allowed: true, Generation: 1, TTL: 2 * time.Minute, CheckEvent: eventPolicy}
			if c.revoked.Load() {
				decision.Generation = 2
				if request.Principal == "0" {
					decision.Allowed = false
					select {
					case c.denied <- time.Now():
					default:
					}
				}
			}
			decisions[i] = decision
		}
		return decisions, nil
	}
}

func run(ctx context.Context, binary string, events int, eventPolicy bool) error {
	if binary == "" || events <= 0 || events > 400 {
		return errors.New("-server is required and -events must be between 1 and 400")
	}
	counters := counters{denied: make(chan time.Time, 1)}
	auth, err := control.NewAuthorizationHandler(appID, authorizerToken, counters.authorize(eventPolicy))
	if err != nil {
		return err
	}
	authorizer := httptest.NewServer(auth)
	defer authorizer.Close()

	process, err := launch(ctx, binary, authorizer.URL)
	if err != nil {
		return err
	}
	defer func() { _ = process.stop() }()

	registry, err := control.NewClient("http://"+process.control, appID, controlToken)
	if err != nil {
		return err
	}
	sockets, err := openSockets(ctx, process.public, registry)
	defer closeSockets(sockets)
	if err != nil {
		return err
	}

	beforeLoad := counters.leases.Load()
	result, err := exercise(ctx, process, sockets[:recipients], events)
	if err != nil {
		return err
	}
	var batches int64
	if eventPolicy {
		batches = int64(events * ((recipients + control.MaxBatch - 1) / control.MaxBatch))
	}
	leases, eventBatches := counters.leases.Load(), counters.eventBatches.Load()
	if beforeLoad < recipients || leases != beforeLoad || eventBatches != batches {
		return fmt.Errorf("authorization requests: %d initial lease calls, %d during load and %d event batches (want %d event batches)",
			beforeLoad, leases-beforeLoad, eventBatches, batches)
	}
	queue, err := registry.QueueStats(ctx)
	if err != nil {
		return fmt.Errorf("read outbound queue gauges: %w", err)
	}
	if queue.PeakFrames == 0 {
		return errors.New("outbound queue high-water mark was not recorded")
	}
	revoke, err := checkRevocation(ctx, &counters, registry, process.public, sockets[:2], events)
	if err != nil {
		return err
	}
	closeSockets(sockets)
	if err := process.stop(); err != nil {
		return fmt.Errorf("stop standalone server: %w", err)
	}
	slog.Info("capacity check passed",
		"connections", connections, "recipients", recipients, "eventBytes", payloadSize,
		"events", events, "hertz", int(time.Second/publishInterval), "deliveries", len(result.latencies),
		"elapsed", result.elapsed, "eventPolicy", eventPolicy,
		"leaseCalls", leases, "eventBatchCalls", eventBatches,
		"queuedFramesAfterLoad", queue.QueuedFrames, "queuedBytesAfterLoad", queue.QueuedBytes,
		"peakQueuedFrames", queue.PeakFrames, "peakQueuedBytes", queue.PeakBytes,
		"revocationPolicyDenial", revoke.denial, "revocationDeliveryProbe", revoke.probe,
		"p50", result.percentile(0.50), "p95", result.percentile(0.95), "p99", result.percentile(0.99),
		"sampledPeakRSSKiB", result.peakRSS, "processUserCPU", process.cmd.ProcessState.UserTime(),
		"processSystemCPU", process.cmd.ProcessState.SystemTime())
	return nil
}

type child struct {
	cmd             *exec.Cmd
	public, control string
	stopped         bool
	err             error
}

func launch(ctx context.Context, binary, authorizer string) (*child, error) {
	dir, err := os.MkdirTemp("", "gowebsocket-capacity-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "config.json")
	config, err := json.Marshal(map[string]any{
		"allowMissingOrigin": true,
		"public":             map[string]string{"address": "127.0.0.1:0"},
		"control":            map[string]string{"address": "127.0.0.1:0"},
		"apps": []map[string]string{{
			"id": appID, "key": appKey, "secret": appSecret, "controlToken": controlToken,
			"authorizerOrigin": authorizer, "authorizerToken": authorizerToken,
		}},
	})
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, config, 0o600); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, binary, "-config", path)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	process := &child{cmd: cmd}
	scanner := bufio.NewScanner(stderr)
	for _, addr := range []*string{&process.public, &process.control} {
		if err := readAddress(scanner, addr); err != nil {
			_ = process.stop()
			return nil, err
		}
	}
	go func() {
		for scanner.Scan() {
			slog.Debug("standalone", "log", scanner.Text())
		}
	}()
	return process, nil
}

func readAddress(scanner *bufio.Scanner, addr *string) error {
	if !scanner.Scan() {
		return errors.New("standalone listener log missing")
	}
	for _, field := range strings.Fields(scanner.Text()) {
		if value, ok := strings.CutPrefix(field, "address=127.0.0.1:"); ok {
			*addr = "127.0.0.1:" + value
			return nil
		}
	}
	return fmt.Errorf("unexpected listener log: %s", scanner.Text())
}

func (p *child) stop() error {
	if !p.stopped {
		p.stopped = true
		_ = p.cmd.Process.Signal(os.Interrupt)
		p.err = p.cmd.Wait()
	}
	return p.err
}

func openSockets(ctx context.Context, address string, registry *control.Client) ([]*ws.Conn, error) {
	sockets := make([]*ws.Conn, 0, connections)
	dialer := ws.Dialer{HandshakeTimeout: 3 * time.Second}
	endpoint := "ws://" + address + "/app/" + appKey + "?protocol=7&client=js&version=8.6.0"
	for i := range connections {
		conn, resp, err := dialer.DialContext(ctx, endpoint, nil)
		if err != nil {
			if resp != nil {
				_ = resp.Body.Close()
			}
			return sockets, fmt.Errorf("dial socket %d: %w", i, err)
		}
		sockets = append(sockets, conn)
		if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			return sockets, err
		}
		var handshake struct {
			SocketID string `json:"socket_id"` //nolint:tagliatelle // Pusher wire field.
		}
		if err := readWire(conn, "pusher:connection_established", &handshake); err != nil {
			return sockets, err
		}
		if i < recipients {
			member := strconv.Itoa(i)
			if err := subscribe(ctx, conn, registry, handshake.SocketID, member); err != nil {
				return sockets, fmt.Errorf("subscribe socket %d: %w", i, err)
			}
		}
		if err := conn.SetReadDeadline(time.Time{}); err != nil {
			return sockets, err
		}
		if i >= recipients {
			go readIdleSocket(conn)
		}
	}
	return sockets, nil
}

// Read protocol control frames so idle sockets answer ping during a longer run.
func readIdleSocket(conn *ws.Conn) {
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

func subscribe(ctx context.Context, conn *ws.Conn, registry *control.Client, socketID, member string) error {
	err := registry.Register(ctx, pusher.Binding{
		AppID: appID, SocketID: socketID, Channel: channel, Principal: member, SessionRef: "session-" + member,
		Generation: 1,
	})
	if err != nil {
		return err
	}
	if err := conn.WriteJSON(map[string]any{
		"event": "pusher:subscribe", dataKey: map[string]string{
			channelKey: channel, "auth": appKey + ":" + hmacHex(appSecret, socketID+":"+channel),
		},
	}); err != nil {
		return err
	}
	return readWire(conn, "pusher_internal:subscription_succeeded", &struct{}{})
}

type revocationTiming struct {
	denial time.Duration
	probe  time.Duration
}

func checkRevocation(
	ctx context.Context, counters *counters, registry *control.Client, address string, sockets []*ws.Conn, seq int,
) (revocationTiming, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	for _, socket := range sockets {
		if err := socket.SetReadDeadline(deadline); err != nil {
			return revocationTiming{}, err
		}
		if err := socket.WriteJSON(map[string]any{
			"event": "pusher:subscribe", dataKey: map[string]string{channelKey: probeChannel},
		}); err != nil {
			return revocationTiming{}, err
		}
		if err := readWire(socket, "pusher_internal:subscription_succeeded", &struct{}{}); err != nil {
			return revocationTiming{}, err
		}
	}

	start := time.Now()
	counters.revoked.Store(true)
	if err := registry.Invalidate(ctx, pusher.Invalidation{AppID: appID, Principal: "0", MinGeneration: 2}); err != nil {
		return revocationTiming{}, err
	}
	client := &http.Client{Timeout: 3 * time.Second}
	if err := publish(ctx, client, address, channel, seq); err != nil {
		return revocationTiming{}, err
	}
	if err := publish(ctx, client, address, probeChannel, seq+1); err != nil {
		return revocationTiming{}, err
	}

	var sample struct {
		Seq int `json:"seq"`
	}
	if err := readWire(sockets[0], eventName, &sample); err != nil {
		return revocationTiming{}, err
	}
	probeAt := time.Now()
	if sample.Seq != seq+1 {
		return revocationTiming{}, errors.New("revoked socket received protected publication before its public marker")
	}
	// The marker runs on a separate subscription and may overtake the
	// protected publication while it is waiting for policy checks.
	if err := confirmBoth(sockets[1], seq); err != nil {
		return revocationTiming{}, err
	}
	select {
	case deniedAt := <-counters.denied:
		if err := confirmQuiet(sockets[0]); err != nil {
			return revocationTiming{}, err
		}
		return revocationTiming{denial: deniedAt.Sub(start), probe: probeAt.Sub(start)}, nil
	case <-ctx.Done():
		return revocationTiming{}, ctx.Err()
	}
}

func confirmBoth(conn *ws.Conn, protectedSeq int) error {
	var first, second struct {
		Seq int `json:"seq"`
	}
	if err := readWire(conn, eventName, &first); err != nil {
		return err
	}
	if err := readWire(conn, eventName, &second); err != nil {
		return err
	}
	if min(first.Seq, second.Seq) != protectedSeq || max(first.Seq, second.Seq) != protectedSeq+1 {
		return errors.New("unaffected socket missed protected publication or public marker")
	}
	return nil
}

func confirmQuiet(conn *ws.Conn) error {
	if err := conn.SetReadDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
		return err
	}
	_, _, err := conn.ReadMessage()
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("revoked socket received a frame after its public marker")
}

func closeSockets(sockets []*ws.Conn) {
	for _, conn := range sockets {
		_ = conn.Close()
	}
}

func readWire(conn *ws.Conn, name string, dest any) error {
	var wire struct {
		Event string `json:"event"`
		Data  string `json:"data"`
	}
	if err := conn.ReadJSON(&wire); err != nil {
		return err
	}
	if wire.Event != name {
		return fmt.Errorf("unexpected event %q, wanted %q", wire.Event, name)
	}
	return json.Unmarshal([]byte(wire.Data), dest)
}

type observation struct {
	latencies []time.Duration
	peakRSS   int64
	elapsed   time.Duration
}

func (o observation) percentile(n float64) time.Duration {
	return o.latencies[int(float64(len(o.latencies)-1)*n)]
}

type readings struct {
	latencies []time.Duration
	err       error
}

func exercise(ctx context.Context, process *child, sockets []*ws.Conn, events int) (observation, error) {
	results := make(chan readings, len(sockets))
	readDeadline := time.Now().Add(time.Duration(events)*publishInterval + 5*time.Second)
	for _, socket := range sockets {
		if err := socket.SetReadDeadline(readDeadline); err != nil {
			return observation{}, err
		}
		go func() { results <- readPublications(socket, events) }()
	}

	start := time.Now()
	client := &http.Client{Timeout: 3 * time.Second}
	tick := time.NewTicker(publishInterval)
	defer tick.Stop()
	outcome := observation{latencies: make([]time.Duration, 0, len(sockets)*events), peakRSS: -1}
	for i := range events {
		select {
		case <-ctx.Done():
			return observation{}, ctx.Err()
		case <-tick.C:
		}
		if err := publish(ctx, client, process.public, channel, i); err != nil {
			return observation{}, err
		}
		if i%5 == 0 {
			outcome.peakRSS = max(outcome.peakRSS, rssKiB(ctx, process.cmd.Process.Pid))
		}
	}
	for range sockets {
		result := <-results
		if result.err != nil {
			return observation{}, result.err
		}
		outcome.latencies = append(outcome.latencies, result.latencies...)
	}
	outcome.elapsed = time.Since(start)
	slices.Sort(outcome.latencies)
	return outcome, nil
}

func readPublications(conn *ws.Conn, expected int) readings {
	result := readings{latencies: make([]time.Duration, 0, expected)}
	for i := range expected {
		var item struct {
			Sent int64 `json:"sent"`
			Seq  int   `json:"seq"`
		}
		if err := readWire(conn, eventName, &item); err != nil {
			result.err = fmt.Errorf("received %d/%d events: %w", i, expected, err)
			break
		}
		if item.Seq != i {
			result.err = fmt.Errorf("sequence mismatch: received %d, wanted %d", item.Seq, i)
			break
		}
		result.latencies = append(result.latencies, time.Since(time.Unix(0, item.Sent)))
	}
	return result
}

func publish(ctx context.Context, client *http.Client, address, topic string, seq int) error {
	prefix := fmt.Sprintf(`{"sent":%d,"seq":%d,"padding":"`, time.Now().UnixNano(), seq)
	const suffix = `"}`
	data := prefix + strings.Repeat("0", payloadSize-len(prefix)-len(suffix)) + suffix
	body, err := json.Marshal(map[string]string{"name": eventName, dataKey: data, channelKey: topic})
	if err != nil {
		return err
	}
	// The Pusher v7 HTTP signature uses the MD5 digest of the raw request body.
	digest := md5.Sum(body) //nolint:gosec // Pusher authenticates this checksum by HMAC-SHA256.
	query := url.Values{"auth_key": {appKey}, "auth_version": {"1.0"}, "body_md5": {hex.EncodeToString(digest[:])}}
	query.Set("auth_timestamp", strconv.FormatInt(time.Now().Unix(), 10))
	path := "/apps/" + appID + "/events"
	signature := hmacHex(appSecret, "POST\n"+path+"\n"+query.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"http://"+address+path+"?"+query.Encode()+"&auth_signature="+signature, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("publish returned HTTP %d", res.StatusCode)
	}
	_, err = io.Copy(io.Discard, res.Body)
	return err
}

func hmacHex(secret, payload string) string {
	h := hmac.New(sha256.New, []byte(secret))
	_, _ = h.Write([]byte(payload))
	return hex.EncodeToString(h.Sum(nil))
}

func rssKiB(ctx context.Context, pid int) int64 {
	//nolint:gosec // The only subprocess argument is the numeric PID returned by the OS.
	out, err := exec.CommandContext(ctx, "ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return -1
	}
	kib, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return -1
	}
	return kib
}
