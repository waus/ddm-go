package p2p

import (
	"context"
	"sync"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	kaddht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/discovery"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
)

var (
	_ proto.Source = (*P2PClient)(nil)
	_ model.Source = (*P2PClient)(nil)
)

type rpcRequest struct {
	_          struct{} `cbor:",toarray"`
	Method     uint8
	SyncBlobID [][]byte
	NodeID     []byte
	BlobID     []byte
	Blob       []byte
}

type rpcResponse struct {
	_       struct{} `cbor:",toarray"`
	Status  uint8
	Error   string
	Peers   []string
	Configs []rpcConfigRecord
	Blobs   []rpcBlobResult
	Node    *rpcMessageIndexNode
}

type rpcConfigRecord struct {
	_       struct{} `cbor:",toarray"`
	Version uint8
	Payload []byte
}

type rpcBlobResult struct {
	_       struct{} `cbor:",toarray"`
	ID      []byte
	Payload []byte
}

type rpcMessageIndexNode struct {
	_      struct{}               `cbor:",toarray"`
	Leaf   *rpcMessageIndexLeaf   `cbor:"1,omitempty"`
	Branch *rpcMessageIndexBranch `cbor:"2,omitempty"`
}

type rpcMessageIndexLeaf struct {
	_          struct{} `cbor:",toarray"`
	SyncBlobID []byte
	TTL        uint32
}

type rpcMessageIndexBranch struct {
	_             struct{} `cbor:",toarray"`
	Prefix        string
	ChildrenCount uint32
	MinTTL        uint32
	MaxTTL        uint32
	ChildrenIDs   [][]byte
}

type Server struct {
	source      proto.Source
	store       identityStore
	publicRelay bool
	listenAddrs []string
	discovered  *discoveryPeerPool

	mu     sync.Mutex
	host   host.Host
	dht    *kaddht.IpfsDHT
	disco  discovery.Discovery
	pinger *ping.PingService
	cancel context.CancelFunc
}

type identityStore interface {
	GetP2PIdentityPrivateKey(ctx context.Context) ([]byte, error)
	UpsertP2PIdentityPrivateKey(ctx context.Context, privateKey []byte) error
}
