package pusher

import (
	"context"
	"encoding/json"
	"time"
)

// ClusterConfig is the opt-in server-side transport boundary. Laravel and
// Echo do not depend on it. A cluster integration owns distributed leases,
// Redis subscriptions, and the independent signed control routing.
type ClusterConfig struct {
	SocketPrefix   uint64
	WriterDeadline func() (time.Time, bool)
	Relay          func(ClusterPublication) (func() error, error)
	Join           func(context.Context, ClusterPresenceClaim) (ClusterPresenceView, error)
	Leave          func(ClusterPresenceClaim)
}

type ClusterPublication struct {
	AppID          string
	Channels       []string
	Event          Event
	ExceptSocket   string
	PresenceSender string // Authenticated by the origin gateway for presence client events.
}

type ClusterPresenceClaim struct {
	AppID, Channel, SocketID, UserID, LeaseID string
	Info                                      json.RawMessage
}

type ClusterPresenceView struct {
	Epoch    string
	Revision uint64
	Members  map[string]json.RawMessage
}

// NewCluster installs all transport hooks before callers can accept sockets.
// Relay prepares a packet and returns its nonblocking queue admission function.
// Relay, its returned function, and Leave must not perform I/O or wait for consumers.
func NewCluster(cfg Config, cluster ClusterConfig) (*Server, error) {
	if cluster.SocketPrefix == 0 || cluster.WriterDeadline == nil || cluster.Relay == nil ||
		cluster.Join == nil || cluster.Leave == nil {
		return nil, ErrInvalid
	}
	s, err := New(cfg)
	if err != nil {
		return nil, err
	}
	s.clusterPrefix = cluster.SocketPrefix
	s.writerLease = cluster.WriterDeadline
	s.relay = func(m peerPublication) (func() error, error) {
		return cluster.Relay(ClusterPublication{
			AppID: m.appID, Channels: m.channels, Event: m.event, ExceptSocket: m.exceptSocket,
			PresenceSender: m.presenceSender,
		})
	}
	s.presencePeer = &peerPresenceHooks{
		join: func(ctx context.Context, claim peerPresenceClaim) (peerPresenceView, error) {
			view, err := cluster.Join(ctx, claim.public())
			return peerPresenceView{epoch: view.Epoch, revision: view.Revision, members: view.Members}, err
		},
		leave: func(claim peerPresenceClaim) { cluster.Leave(claim.public()) },
	}
	return s, nil
}

// ReceiveClusterPublication uses the ordinary local recipient policy and does
// not send the event back to the cluster.
func (s *Server) ReceiveClusterPublication(ctx context.Context, m ClusterPublication) error {
	return s.receivePeer(ctx, peerPublication{
		appID: m.AppID, channels: m.Channels, event: m.Event, exceptSocket: m.ExceptSocket,
		presenceSender: m.PresenceSender,
	})
}

func (s *Server) ReceiveClusterPresence(app, channel string, view ClusterPresenceView) error {
	return s.receivePeerPresence(app, channel, peerPresenceView{epoch: view.Epoch, revision: view.Revision, members: view.Members})
}

func (c peerPresenceClaim) public() ClusterPresenceClaim {
	return ClusterPresenceClaim{
		AppID: c.appID, Channel: c.channel, SocketID: c.socketID, UserID: c.userID, LeaseID: c.leaseID, Info: c.info,
	}
}
