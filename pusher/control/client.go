package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/assurrussa/gowebsocket/pusher"
)

// Invalidation can wait for an already committed WebSocket write.
const invalidationTimeout = 5 * time.Second

// Client sends control or authorization requests for one application.
type Client struct {
	origin, appID, token string
	http                 *http.Client
}

// NewClient connects to a private HTTPS endpoint or a loopback HTTP endpoint.
func NewClient(origin, appID, token string) (*Client, error) {
	if !validApplication(appID) || !validToken(token) {
		return nil, errors.New("control: invalid application or credentials")
	}
	u, err := url.Parse(origin)
	if err != nil || !validOrigin(u) {
		return nil, errors.New("control: expected an HTTPS or loopback HTTP service origin")
	}
	dialer := net.Dialer{Timeout: requestTimeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext: dialer.DialContext, TLSHandshakeTimeout: requestTimeout, ForceAttemptHTTP2: true,
		MaxConnsPerHost: 16, MaxIdleConnsPerHost: 16, IdleConnTimeout: time.Minute,
	}
	return &Client{
		origin: strings.TrimRight(u.String(), "/"), appID: appID, token: token,
		http: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func validOrigin(u *url.URL) bool {
	if u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery ||
		(u.Path != "" && u.Path != "/") || u.RawPath != "" {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	host := u.Hostname()
	ip, _ := netip.ParseAddr(host)
	return u.Scheme == "http" && (host == "localhost" || ip.Unmap().IsLoopback())
}

// Register registers an already authenticated subscription with the server.
func (c *Client) Register(ctx context.Context, binding pusher.Binding) error {
	if binding.AppID != c.appID {
		return errors.New("control: application mismatch")
	}
	return c.post(ctx, bindings, binding, http.StatusNoContent, nil)
}

// Invalidate tells the server to stop using affected authorization decisions.
func (c *Client) Invalidate(ctx context.Context, invalidation pusher.Invalidation) error {
	if invalidation.AppID != c.appID {
		return errors.New("control: application mismatch")
	}
	return c.post(ctx, invalidations, invalidation, http.StatusNoContent, nil)
}

// Authorize asks the application for one decision per input, in the same order.
func (c *Client) Authorize(ctx context.Context, requests []pusher.AccessRequest) ([]pusher.AccessDecision, error) {
	batch, err := splitBatch(c.appID, requests)
	if err != nil {
		return nil, err
	}
	var decisions []pusher.AccessDecision
	if err := c.post(ctx, authorize, batch, http.StatusOK, &decisions); err != nil {
		return nil, err
	}
	if len(decisions) != len(requests) {
		return nil, errors.New("control: unexpected number of authorization decisions")
	}
	return decisions, nil
}

// QueueStats reads the app's outbound queue gauges on the control listener.
func (c *Client) QueueStats(ctx context.Context) (pusher.QueueStats, error) {
	var stats pusher.QueueStats
	err := c.request(ctx, http.MethodGet, queueStats, nil, http.StatusOK, &stats)
	return stats, err
}

func (c *Client) post(ctx context.Context, operation string, input any, status int, result any) error {
	body, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("encode control request: %w", err)
	}
	if len(body) > maxRequestBytes {
		return errors.New("control: request too large")
	}
	return c.request(ctx, http.MethodPost, operation, bytes.NewReader(body), status, result)
}

func (c *Client) request(ctx context.Context, method, operation string, body io.Reader, status int, result any) error {
	timeout := requestTimeout
	if operation == invalidations {
		timeout = invalidationTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	url := c.origin + Prefix + "/apps/" + c.appID + "/" + operation
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return fmt.Errorf("create control request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("send control request: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxResponseBytes))
		return fmt.Errorf("control: %s returned HTTP %d", operation, res.StatusCode)
	}
	if result == nil {
		return nil
	}
	payload, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read control response: %w", err)
	}
	if len(payload) > maxResponseBytes {
		return errors.New("control: response too large")
	}
	return decode(bytes.NewReader(payload), result)
}
