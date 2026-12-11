package barrier

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrExpired = errors.New("cluster barrier: writer lease must not be reopened")

// WriterLease bounds how long one node may continue protected delivery if
// coordination fails. One instance belongs to one gateway boot identity. A
// caller must take the returned deadline as a hard cap on the physical write
// deadline; checking once before writing is insufficient.
type WriterLease struct {
	control     *Coordinator
	node        string
	ttl         time.Duration
	margin      time.Duration
	renewMu     sync.Mutex
	mu          sync.RWMutex
	localExpiry time.Time
	closed      bool
}

func NewWriterLease(control *Coordinator, node string, ttl, margin time.Duration) (*WriterLease, error) {
	if control == nil || node == "" || len(node) > 128 || ttl < time.Second || ttl > time.Minute ||
		margin < time.Millisecond || margin >= ttl/2 {
		return nil, ErrInvalid
	}
	return &WriterLease{control: control, node: node, ttl: ttl, margin: margin}, nil
}

// Renew makes the Redis liveness record last longer than the local deadline.
// Starting the local TTL before round-trip avoids depending on synchronized
// wall clocks. A connection that outlives its deadline can never be reopened
// implicitly: stop its old sockets and create a fresh boot identity.
func (l *WriterLease) Renew(ctx context.Context) error {
	l.renewMu.Lock()
	defer l.renewMu.Unlock()

	start := time.Now()
	l.mu.RLock()
	closed, oldExpiry := l.closed, l.localExpiry
	l.mu.RUnlock()
	if closed || (!oldExpiry.IsZero() && !start.Before(oldExpiry)) {
		l.Stop()
		return ErrExpired
	}
	if err := l.control.Renew(ctx, l.node, l.ttl, oldExpiry.IsZero()); err != nil {
		return err
	}
	next := start.Add(l.ttl - l.margin)
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || !now.Before(next) || (!oldExpiry.IsZero() && !now.Before(oldExpiry)) {
		l.closed = true
		return ErrExpired
	}
	l.localExpiry = next
	return nil
}

func (l *WriterLease) Deadline() (time.Time, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.localExpiry, !l.closed && time.Now().Before(l.localExpiry)
}

func (l *WriterLease) Stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
}
