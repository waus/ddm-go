package model

import (
	"context"

	"github.com/waus/ddm-go/pkg/proto"
)

type SyncSourceFlags uint32

func (f SyncSourceFlags) Has(flag SyncSourceFlags) bool {
	return f&flag == flag
}

// Source combines proto.Source with sync source metadata.
type Source interface {
	proto.Source
	ID() string
	Flags() SyncSourceFlags
	DiscoverPeers(ctx context.Context) ([]string, error)
	Stop()
}

type Server interface {
	Start(ctx context.Context, source proto.Source) error
	Stop(ctx context.Context)
	ProtocolName() string
}

type Transport interface {
	ProtocolName() string
	PeerMatch(id string) bool
	CreatePeerSource(ctx context.Context, id string) (Source, error)
}

type PeerDiscoverer interface {
	ProtocolName() string
	DiscoverPeers(ctx context.Context) ([]string, error)
}

// ShardDiscovery locates peers maintaining a stream range.
type ShardDiscovery interface {
	FindShardPeers(context.Context, proto.StreamID) ([]Source, error)
}
