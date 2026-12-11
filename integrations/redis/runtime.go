// Package rediscluster connects the gateway to an optional Redis peer plane.
package rediscluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/assurrussa/gowebsocket/gateway"
	"github.com/assurrussa/gowebsocket/pusher"
	"github.com/redis/go-redis/v9"

	"github.com/assurrussa/gowebsocket/integrations/redis/internal/barrier"
	"github.com/assurrussa/gowebsocket/integrations/redis/internal/owners"
	"github.com/assurrussa/gowebsocket/integrations/redis/internal/relay"
	"github.com/assurrussa/gowebsocket/integrations/redis/internal/roster"
)

const (
	nodeTTL         = 20 * time.Second
	heartbeatEvery  = 4 * time.Second
	controlTimeout  = 5 * time.Second
	operationBound  = 3 * time.Second
	pollInterval    = 20 * time.Millisecond
	presenceWorkers = 8
	ownerApp        = "gateway-node"
	wireLimit       = 1 << 20
)

type Options struct {
	URL       string
	Namespace string
}

// Build returns the optional runtime builder for the shared gateway runner.
func Build(opts Options) gateway.Builder {
	return func(ctx context.Context, cfg pusher.Config) (gateway.Runtime, error) {
		config, err := redis.ParseURL(opts.URL)
		if err != nil || opts.Namespace == "" {
			return gateway.Runtime{}, errors.New("gowebsocket cluster: valid Redis URL and namespace required")
		}
		config.ContextTimeoutEnabled = true
		config.MaxRetries = -1
		c := redis.NewClient(config)
		r, err := start(ctx, cfg, c, opts.Namespace, nodeTTL+time.Second)
		if err != nil {
			_ = c.Close()
			return gateway.Runtime{}, err
		}
		return gateway.Runtime{Server: r.server, Registry: r, Failed: r.failed, Close: r.close}, nil
	}
}

type runtime struct {
	ctx       context.Context //nolint:containedctx // Runtime owns background workers and shuts them down with its server.
	stop      context.CancelFunc
	workers   sync.WaitGroup
	failOnce  sync.Once
	failed    chan error
	client    *redis.Client
	node      string
	namespace string
	server    *pusher.Server
	relay     *relay.Relay
	inbox     *relay.Inbox
	sub       *redis.PubSub
	barrier   *barrier.Coordinator
	owner     *owners.Store
	presence  *roster.Store
	lease     *barrier.WriterLease
	events    chan []byte
	leaves    chan pusher.ClusterPresenceClaim
	requests  chan redis.Message
	mu        sync.Mutex
	active    map[string]pusher.ClusterPresenceClaim
}

func start(
	parent context.Context, cfg pusher.Config, client *redis.Client, ns string, quarantine time.Duration,
) (*runtime, error) {
	if len(ns) > 64 || strings.ContainsAny(ns, "{}:\r\n\x00") {
		return nil, errors.New("gowebsocket cluster: invalid Redis namespace")
	}
	ctx, stop := context.WithCancel(parent)
	r := &runtime{
		ctx: ctx, stop: stop, client: client, namespace: ns, failed: make(chan error, 1),
		events: make(chan []byte, 128), leaves: make(chan pusher.ClusterPresenceClaim, 128),
		requests: make(chan redis.Message, 64), active: make(map[string]pusher.ClusterPresenceClaim),
	}
	startup, cancel := context.WithTimeout(ctx, quarantine+controlTimeout)
	defer cancel()
	err := r.prepare(startup, cfg, quarantine)
	if err != nil {
		shutdown, done := context.WithTimeout(context.WithoutCancel(parent), operationBound)
		defer done()
		if r.server != nil {
			_ = r.server.Shutdown(shutdown)
		}
		_ = r.close(shutdown)
		return nil, err
	}
	return r, nil
}

func (r *runtime) prepare(ctx context.Context, cfg pusher.Config, quarantine time.Duration) error {
	var err error
	r.barrier, err = barrier.New(ctx, r.client, r.namespace, quarantine)
	if err != nil {
		return err
	}
	prefix, err := r.barrier.Allocate(ctx)
	if err != nil {
		return err
	}
	r.node = strconv.FormatUint(prefix, 10)
	if err := r.prepareAdapters(ctx); err != nil {
		return err
	}
	//nolint:contextcheck // Runner owns and shuts down the server lifecycle.
	r.server, err = pusher.NewCluster(cfg, pusher.ClusterConfig{
		SocketPrefix: prefix, WriterDeadline: r.lease.Deadline,
		Relay: r.enqueueEvent, Join: r.joinPresence, Leave: r.enqueueLeave,
	})
	if err != nil {
		return err
	}
	r.run(r.receiveEvents)
	r.run(r.receiveControl)
	r.run(r.handleControl)
	r.run(r.send)
	if err := r.renewNode(ctx); err != nil {
		return err
	}
	r.run(r.heartbeat)
	return nil
}

func (r *runtime) prepareAdapters(ctx context.Context) error {
	var err error
	if r.relay, err = relay.New(r.client, r.namespace, r.node); err != nil {
		return err
	}

	if r.owner, err = owners.New(r.client, r.namespace); err != nil {
		return err
	}
	if r.presence, err = roster.New(r.client, r.namespace, nodeTTL); err != nil {
		return err
	}
	if r.lease, err = barrier.NewWriterLease(r.barrier, r.node, nodeTTL, 2*time.Second); err != nil {
		return err
	}
	if r.inbox, err = r.relay.Open(ctx); err != nil {
		return err
	}
	topics := []string{r.barrier.Topic(), r.owner.Topic(r.node), r.presenceTopic()}
	r.sub = r.client.Subscribe(ctx, topics...)
	for _, name := range topics {
		message, err := r.sub.Receive(ctx)
		ack, ok := message.(*redis.Subscription)
		if err != nil || !ok || ack.Kind != "subscribe" || ack.Channel != name {
			return errors.New("gowebsocket cluster: Redis control subscription not ready")
		}
	}
	return nil
}

func (r *runtime) run(fn func() error) {
	r.workers.Go(func() {
		if err := fn(); err != nil && r.ctx.Err() == nil {
			r.fail(err)
		}
	})
}

func (r *runtime) fail(err error) {
	r.failOnce.Do(func() {
		r.lease.Stop()
		r.failed <- err
		r.stop()
	})
}

func (r *runtime) close(ctx context.Context) error {
	if r.lease != nil {
		r.lease.Stop()
	}
	r.stop()
	if r.inbox != nil {
		_ = r.inbox.Close()
	}
	if r.sub != nil {
		_ = r.sub.Close()
	}
	done := make(chan struct{})
	go func() { r.workers.Wait(); close(done) }()
	select {
	case <-done:
		return r.client.Close()
	case <-ctx.Done():
		return errors.Join(ctx.Err(), r.client.Close())
	}
}

func (r *runtime) renewNode(ctx context.Context) error {
	if err := r.owner.Claim(ctx, ownerApp, r.node, r.node, nodeTTL); err != nil {
		return err
	}
	return r.lease.Renew(ctx)
}

func (r *runtime) heartbeat() error {
	ticker := time.NewTicker(heartbeatEvery)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return nil
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(r.ctx, 2*operationBound)
			err := r.renewPresence(ctx)
			if err == nil {
				err = r.renewNode(ctx)
			}
			cancel()
			if err != nil {
				return err
			}
		}
	}
}

func (r *runtime) enqueueEvent(m pusher.ClusterPublication) (func() error, error) {
	if _, ready := r.lease.Deadline(); !ready {
		return nil, pusher.ErrUnavailable
	}
	data, err := r.relay.Encode(relay.Event{
		AppID: m.AppID, Channels: m.Channels, Name: m.Event.Name, Data: m.Event.Data, ExceptSocket: m.ExceptSocket,
		PresenceSender: m.PresenceSender,
	})
	if err != nil {
		return nil, pusher.ErrInvalid
	}
	return func() error {
		if _, ready := r.lease.Deadline(); !ready {
			return pusher.ErrUnavailable
		}
		select {
		case r.events <- data:
			return nil
		default:
			return pusher.ErrUnavailable
		}
	}, nil
}

func (r *runtime) enqueueLeave(claim pusher.ClusterPresenceClaim) {
	// No Redis I/O under the gateway lock. If the queue was saturated, stop
	// renewing this lease and let Redis remove it when it expires.
	r.mu.Lock()
	delete(r.active, claim.LeaseID)
	r.mu.Unlock()
	select {
	case r.leaves <- claim:
	default:
	}
}

func (r *runtime) send() error {
	for {
		select {
		case <-r.ctx.Done():
			return nil
		case m := <-r.events:
			ctx, cancel := context.WithTimeout(r.ctx, operationBound)
			err := r.relay.Send(ctx, m)
			cancel()
			if err != nil {
				return err
			}
		case member := <-r.leaves:
			ctx, cancel := context.WithTimeout(r.ctx, operationBound)
			view, err := r.presence.LeaveView(ctx, member.AppID, member.Channel, member.LeaseID)
			if err == nil {
				err = r.publishPresence(ctx, member, view)
			}
			cancel()
			if err != nil {
				return err
			}
		}
	}
}

func (r *runtime) receiveEvents() error {
	for r.ctx.Err() == nil {
		m, err := r.inbox.Receive(r.ctx)
		if err != nil {
			return err
		}
		// Local queue saturation, a removed application, or an invalid peer
		// event do not create an obligation to duplicate the notification.
		_ = r.server.ReceiveClusterPublication(r.ctx, pusher.ClusterPublication{
			AppID: m.AppID, Channels: m.Channels, Event: pusher.Event{Name: m.Name, Data: m.Data}, ExceptSocket: m.ExceptSocket,
			PresenceSender: m.PresenceSender,
		})
	}
	return nil
}

func (r *runtime) receiveControl() error {
	for r.ctx.Err() == nil {
		raw, err := r.sub.Receive(r.ctx)
		if err != nil {
			return err
		}
		msg, ok := raw.(*redis.Message)
		if !ok {
			return errors.New("gowebsocket cluster: Redis control stream was reset")
		}
		if len(msg.Payload) > wireLimit {
			continue
		}
		if msg.Channel == r.presenceTopic() {
			var view presenceNotice
			if json.Unmarshal([]byte(msg.Payload), &view) == nil {
				_ = r.server.ReceiveClusterPresence(view.App, view.Channel, coreView(view.View))
			}
			continue
		}
		select {
		case r.requests <- *msg:
		default:
			return errors.New("gowebsocket cluster: Redis control backlog exceeded")
		}
	}
	return nil
}

func (r *runtime) handleControl() error {
	for {
		select {
		case <-r.ctx.Done():
			return nil
		case m := <-r.requests:
			switch m.Channel {
			case r.owner.Topic(r.node):
				var req owners.Request
				var binding pusher.Binding
				if json.Unmarshal([]byte(m.Payload), &req) != nil ||
					json.Unmarshal(req.Body, &binding) != nil ||
					!strings.HasPrefix(binding.SocketID, r.node+".") {
					continue
				}
				accepted := r.server.Register(binding) == nil
				ctx, cancel := context.WithTimeout(r.ctx, operationBound)
				_, err := r.owner.Finish(ctx, req, r.node, accepted)
				cancel()
				if err != nil {
					return err
				}
			case r.barrier.Topic():
				var notice barrier.Notice
				if json.Unmarshal([]byte(m.Payload), &notice) != nil {
					continue
				}
				if err := r.server.Invalidate(pusher.Invalidation(notice.Revocation)); err != nil {
					continue
				}
				ctx, cancel := context.WithTimeout(r.ctx, operationBound)
				err := r.barrier.Ack(ctx, notice, r.node)
				cancel()
				if err != nil {
					return err
				}
			}
		}
	}
}

func (r *runtime) Register(binding pusher.Binding) error {
	node, _, found := strings.Cut(binding.SocketID, ".")
	if !found {
		return pusher.ErrInvalid
	}
	if _, ready := r.lease.Deadline(); !ready {
		return pusher.ErrUnavailable
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return pusher.ErrUnavailable
	}
	data, err := json.Marshal(binding)
	if err != nil {
		return pusher.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(r.ctx, controlTimeout)
	defer cancel()
	req := owners.Request{ID: hex.EncodeToString(id[:]), App: ownerApp, Socket: node, Body: data}
	if _, err := r.owner.Send(ctx, req, controlTimeout); err != nil {
		if errors.Is(err, owners.ErrUnknown) {
			return pusher.ErrUnknownSocket
		}
		return pusher.ErrUnavailable
	}
	return wait(ctx, func() (bool, error) {
		ready, accepted, err := r.owner.Result(ctx, req)
		if err != nil {
			return false, pusher.ErrUnavailable
		}
		if ready && !accepted {
			return true, pusher.ErrInvalid
		}
		return ready, nil
	})
}

func (r *runtime) Invalidate(value pusher.Invalidation) error {
	if _, ready := r.lease.Deadline(); !ready {
		return pusher.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(r.ctx, controlTimeout)
	defer cancel()
	notice, err := r.barrier.Begin(ctx, barrier.Revocation(value), controlTimeout, r.node)
	if errors.Is(err, barrier.ErrInvalid) {
		return pusher.ErrInvalid
	}
	if err != nil {
		return pusher.ErrUnavailable
	}
	return wait(ctx, func() (bool, error) {
		ready, err := r.barrier.Complete(ctx, notice)
		if err != nil {
			return false, pusher.ErrUnavailable
		}
		return ready, nil
	})
}

func wait(ctx context.Context, done func() (bool, error)) error {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		ok, err := done()
		if err != nil || ok {
			return err
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return pusher.ErrUnavailable
		}
	}
}

type presenceNotice struct {
	App     string      `json:"app"`
	Channel string      `json:"channel"`
	View    roster.View `json:"view"`
}

func (r *runtime) presenceTopic() string { return r.namespace + ":presence" }

func coreView(view roster.View) pusher.ClusterPresenceView {
	m := make(map[string]json.RawMessage, len(view.Members))
	for _, member := range view.Members {
		m[member.ID] = member.Info
	}
	return pusher.ClusterPresenceView{Epoch: view.Epoch, Revision: view.Revision, Members: m}
}

func (r *runtime) publishPresence(ctx context.Context, claim pusher.ClusterPresenceClaim, view roster.View) error {
	// The roster stores the already validated JSON. Do not turn a legal
	// profile into an oversized one while transporting a snapshot.
	var payload bytes.Buffer
	encoder := json.NewEncoder(&payload)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(presenceNotice{App: claim.AppID, Channel: claim.Channel, View: view}); err != nil {
		return err
	}
	return r.client.Publish(ctx, r.presenceTopic(), payload.Bytes()).Err()
}

func (r *runtime) joinPresence(ctx context.Context, claim pusher.ClusterPresenceClaim) (pusher.ClusterPresenceView, error) {
	if _, ready := r.lease.Deadline(); !ready {
		return pusher.ClusterPresenceView{}, pusher.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, operationBound)
	defer cancel()
	member := roster.Member{ID: claim.UserID, Info: claim.Info}
	view, err := r.presence.JoinView(ctx, claim.AppID, claim.Channel, claim.LeaseID, member)
	if err != nil {
		return pusher.ClusterPresenceView{}, err
	}
	if err := r.publishPresence(ctx, claim, view); err != nil {
		r.enqueueLeave(claim)
		r.fail(err)
		return pusher.ClusterPresenceView{}, err
	}
	r.mu.Lock()
	r.active[claim.LeaseID] = claim
	r.mu.Unlock()
	return coreView(view), nil
}

func (r *runtime) renewPresence(ctx context.Context) error {
	r.mu.Lock()
	claims := make([]pusher.ClusterPresenceClaim, 0, len(r.active))
	for _, claim := range r.active {
		claims = append(claims, claim)
	}
	r.mu.Unlock()
	if len(claims) == 0 {
		return nil
	}
	work := make(chan pusher.ClusterPresenceClaim)
	errs := make(chan error, presenceWorkers)
	for range presenceWorkers {
		go func() {
			var err error
			for claim := range work {
				if err == nil {
					err = r.refreshClaim(ctx, claim)
				}
			}
			errs <- err
		}()
	}
	for _, claim := range claims {
		work <- claim
	}
	close(work)
	var err error
	for range presenceWorkers {
		err = errors.Join(err, <-errs)
	}
	return err
}

func (r *runtime) refreshClaim(ctx context.Context, claim pusher.ClusterPresenceClaim) error {
	view, err := r.presence.RefreshView(ctx, claim.AppID, claim.Channel, claim.LeaseID)
	r.mu.Lock()
	_, active := r.active[claim.LeaseID]
	r.mu.Unlock()
	if !active {
		return nil
	}
	if err != nil {
		return fmt.Errorf("renew presence: %w", err)
	}
	return r.publishPresence(ctx, claim, view)
}
