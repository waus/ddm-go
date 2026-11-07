package p2p

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	ma "github.com/multiformats/go-multiaddr"
)

type P2PClient struct {
	id     string
	host   host.Host
	server *Server
	peer   peer.AddrInfo
	ctx    context.Context
	cancel context.CancelFunc
}

func (s *Server) newP2PClient(upstream string) (*P2PClient, error) {
	id, peerInfo, err := parseSyncSourceUpstream(upstream)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	client := &P2PClient{
		id:     id,
		server: s,
		peer:   *peerInfo,
		ctx:    ctx,
		cancel: cancel,
	}
	return client, nil
}

func parseSyncSourceUpstream(upstream string) (string, *peer.AddrInfo, error) {
	upstream = strings.TrimSpace(upstream)
	if upstream == "" {
		return "", nil, fmt.Errorf("sync source upstream must not be empty")
	}
	maddr, err := ma.NewMultiaddr(upstream)
	if err != nil {
		return "", nil, fmt.Errorf("parse sync source multiaddr: %w", err)
	}
	peerInfo, err := peer.AddrInfoFromP2pAddr(maddr)
	if err != nil {
		return "", nil, fmt.Errorf("parse sync source peer address: %w", err)
	}
	if len(peerInfo.Addrs) == 0 {
		return "", nil, fmt.Errorf("sync source multiaddr must include transport address")
	}
	return upstream, peerInfo, nil
}

func (c *P2PClient) currentHost() host.Host {
	if c.server == nil {
		return c.host
	}
	c.server.mu.Lock()
	h := c.server.host
	c.server.mu.Unlock()
	return h
}

func (c *P2PClient) ID() string {
	return c.id
}

// PeerExchangeKey groups transport addresses belonging to the same peer.
func (c *P2PClient) PeerExchangeKey() string {
	return "p2p:" + c.peer.ID.String()
}

func (c *P2PClient) Flags() model.SyncSourceFlags {
	return model.SyncSourceFlagRouted | model.SyncSourceFlagSupportTree | model.SyncSourceFlagSupportPeerExchange | model.SyncSourceFlagWritable
}

func (c *P2PClient) DiscoverPeers(ctx context.Context) ([]string, error) {
	peers, err := c.requestPeerExchange()
	if err != nil {
		return nil, err
	}
	localHost := c.currentHost()
	if localHost == nil || len(peers) == 0 {
		return peers, nil
	}

	pinger := ping.NewPingService(localHost)
	out := make([]string, 0, len(peers))
	for _, peerAddr := range peers {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		info, err := peer.AddrInfoFromString(peerAddr)
		if err != nil {
			slog.Debug("p2p peer exchange candidate skipped", "peer", peerAddr, "reason", "parse_failed", "error", err)
			continue
		}
		pingCtx, pingCancel := context.WithTimeout(ctx, peerDiscoveryPingTimeout)
		bestAddr, pingErr := pingPeer(pingCtx, localHost, pinger, *info)
		pingCancel()
		if pingErr != nil {
			slog.Debug("p2p peer exchange candidate skipped", "peer_id", info.ID.String(), "reason", "ping_failed", "error", pingErr)
			continue
		}
		sourceUpstream, pingErr := peerAddrWithID(info.ID, bestAddr)
		if pingErr != nil {
			slog.Debug("p2p peer exchange candidate skipped", "peer_id", info.ID.String(), "reason", "build_upstream_failed", "error", pingErr)
			continue
		}
		out = append(out, sourceUpstream)
	}
	return out, nil
}

func (c *P2PClient) requestPeerExchange() ([]string, error) {
	response, err := c.request(c.ctx, rpcRequest{
		Method: rpcMethodGetDiscoveryPeers,
	})
	if err != nil {
		slog.Debug(
			"p2p peer exchange request failed",
			"component", "sync_source_p2p",
			"source_id", c.id,
			"source_peer_id", c.peer.ID.String(),
			"error", err,
		)
		return nil, err
	}
	peers := append([]string(nil), response.Peers...)
	rawPeerCount := len(peers)
	localHost := c.currentHost()
	if localHost != nil {
		peers = filterPeerAddrsExcludingID(peers, localHost.ID())
	}
	slog.Debug(
		"p2p peer exchange request completed",
		"component", "sync_source_p2p",
		"source_id", c.id,
		"source_peer_id", c.peer.ID.String(),
		"raw_peer_count", rawPeerCount,
		"peer_count", len(peers),
	)
	return peers, nil
}

func filterPeerAddrsExcludingID(addrs []string, excluded peer.ID) []string {
	if excluded == "" || len(addrs) == 0 {
		return append([]string(nil), addrs...)
	}
	out := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		info, err := peer.AddrInfoFromString(addr)
		if err == nil && info.ID == excluded {
			continue
		}
		out = append(out, addr)
	}
	return out
}

func (c *P2PClient) Stop() {
	c.cancel()
}

func (c *P2PClient) GetConfigs(ctx context.Context) ([]proto.ConfigRecord, error) {
	response, err := c.request(ctx, rpcRequest{Method: rpcMethodGetConfigs})
	if err != nil {
		return nil, err
	}
	configs := make([]proto.ConfigRecord, 0, len(response.Configs))
	for _, blob := range response.Configs {
		record, err := proto.ParseConfigRecord(blob)
		if err != nil {
			return nil, fmt.Errorf("%w: parse config record: %v", proto.ErrSyncSourceInvalidResponse, err)
		}
		configs = append(configs, record)
	}
	return configs, nil
}

func (c *P2PClient) GetSyncBlobs(ctx context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	wireIDs := make([][]byte, 0, len(ids))
	for _, id := range ids {
		wireIDs = append(wireIDs, id.Bytes())
	}
	response, err := c.request(ctx, rpcRequest{Method: rpcMethodGetSyncBlobs, SyncBlobID: wireIDs})
	if err != nil {
		return nil, err
	}
	if len(response.Blobs) != len(ids) {
		return nil, fmt.Errorf("%w: lookup results count mismatch: got %d, want %d", proto.ErrSyncSourceInvalidResponse, len(response.Blobs), len(ids))
	}

	out := make([]*proto.SyncBlob, len(ids))
	for idx, item := range response.Blobs {
		id, err := syncBlobIDFromBytes(item.ID)
		if err != nil {
			return nil, fmt.Errorf("%w: parse lookup result id: %v", proto.ErrSyncSourceInvalidResponse, err)
		}
		if id != ids[idx] {
			return nil, fmt.Errorf("%w: lookup result id mismatch at index %d", proto.ErrSyncSourceInvalidResponse, idx)
		}
		if item.Payload == nil {
			continue
		}
		if len(item.Payload) > maxSyncBlobLookupPayloadBytes {
			return nil, fmt.Errorf("%w: lookup payload exceeds maximum supported size", proto.ErrSyncSourceInvalidResponse)
		}
		out[idx] = &proto.SyncBlob{
			ID:      id,
			Payload: append([]byte(nil), item.Payload...),
		}
	}
	return out, nil
}

func (c *P2PClient) GetMessageIndexRoot(ctx context.Context) (*proto.MessageIndexNode, error) {
	response, err := c.request(ctx, rpcRequest{Method: rpcMethodGetRoot})
	if err != nil {
		return nil, err
	}
	if response.Node == nil {
		return nil, nil
	}
	node, err := messageIndexNodeFromWire(*response.Node)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", proto.ErrSyncSourceInvalidResponse, err)
	}
	return &node, nil
}

func (c *P2PClient) GetMessageIndexNode(ctx context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	response, err := c.request(ctx, rpcRequest{Method: rpcMethodGetNode, NodeID: id.Bytes()})
	if err != nil {
		return nil, err
	}
	if response.Node == nil {
		return nil, nil
	}
	node, err := messageIndexNodeFromWire(*response.Node)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", proto.ErrSyncSourceInvalidResponse, err)
	}
	if node.Hash() != id {
		return nil, fmt.Errorf("%w: node hash mismatch, expected %s got %s", proto.ErrSyncSourceInvalidResponse, id.Hex(), node.Hash().Hex())
	}
	return &node, nil
}

func (c *P2PClient) Push(ctx context.Context, blob proto.SyncBlob) error {
	_, err := c.request(ctx, rpcRequest{
		Method: rpcMethodPushBlob,
		BlobID: blob.ID.Bytes(),
		Blob:   append([]byte(nil), blob.Payload...),
	})
	return err
}

func (c *P2PClient) request(ctx context.Context, request rpcRequest) (rpcResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithTimeout(ctx, syncSourceRPCRequestTimeout)
	defer cancel()
	logger := slog.With(
		"component", "sync_source_p2p",
		"source_id", c.id,
		"source_peer_id", c.peer.ID.String(),
		"rpc_method", request.Method,
	)

	localHost := c.currentHost()
	if localHost == nil {
		logger.Debug("p2p rpc request skipped", "reason", "host_not_running")
		return rpcResponse{}, proto.ErrSyncSourceUnavailable
	}
	logger = logger.With("local_peer_id", localHost.ID().String())
	logger.Debug("p2p rpc request opening stream", "peer_addrs", multiaddrStrings(c.peer.Addrs), "timeout", syncSourceRPCRequestTimeout)
	localHost.Peerstore().AddAddrs(c.peer.ID, c.peer.Addrs, peerstore.PermanentAddrTTL)
	stream, err := localHost.NewStream(callCtx, c.peer.ID, ProtocolID)
	if err != nil {
		logger.Debug("p2p rpc stream open failed", "error", err)
		return rpcResponse{}, fmt.Errorf("%w: open rpc stream: %v", proto.ErrSyncSourceUnavailable, err)
	}
	defer func() {
		_ = stream.Close()
	}()

	if err := writeRPCFrame(stream, encodeRPCRequest(request), syncSourceRPCWriteDeadline, maxSyncSourceRPCFrameBytes); err != nil {
		_ = stream.Reset()
		logger.Debug("p2p rpc request write failed", "error", err)
		return rpcResponse{}, fmt.Errorf("%w: write rpc request: %v", proto.ErrSyncSourceUnavailable, err)
	}

	responseRaw, err := readRPCFrame(stream, syncSourceRPCReadDeadline, maxSyncSourceRPCFrameBytes)
	if err != nil {
		_ = stream.Reset()
		logger.Debug("p2p rpc response read failed", "error", err)
		return rpcResponse{}, fmt.Errorf("%w: read rpc response: %v", proto.ErrSyncSourceUnavailable, err)
	}

	response, err := decodeRPCResponse(responseRaw)
	if err != nil {
		logger.Debug("p2p rpc response decode failed", "error", err)
		return rpcResponse{}, fmt.Errorf("%w: %v", proto.ErrSyncSourceInvalidResponse, err)
	}
	if response.Status == rpcStatusOK {
		logger.Debug("p2p rpc request completed", "status", response.Status, "peer_count", len(response.Peers))
		return response, nil
	}
	if response.Error == "" {
		response.Error = "sync source request failed"
	}
	logger.Debug("p2p rpc request returned error", "status", response.Status, "error", response.Error)
	switch response.Status {
	case rpcStatusUnavailable:
		return rpcResponse{}, proto.ErrSyncSourceUnavailable
	case rpcStatusBadRequest:
		return rpcResponse{}, fmt.Errorf("%w: %s", proto.ErrSyncSourceRequestFailed, response.Error)
	default:
		return rpcResponse{}, fmt.Errorf("%w: rpc failed: %s", proto.ErrSyncSourceRequestFailed, response.Error)
	}
}

func (c *P2PClient) GetSyncState(ctx context.Context) (proto.SyncState, error) {
	response, err := c.request(ctx, rpcRequest{Method: RPCMethodGetState})
	if err != nil {
		return proto.SyncState{}, err
	}
	state := proto.SyncState{Coverage: make([]proto.StreamPrefix, 0, len(response.Coverage))}
	for _, raw := range response.Coverage {
		prefix, err := proto.ParseStreamPrefix(raw)
		if err != nil {
			return state, fmt.Errorf("%w: %v", proto.ErrSyncSourceInvalidResponse, err)
		}
		state.Coverage = append(state.Coverage, prefix)
	}
	if response.Node != nil {
		node, err := messageIndexNodeFromWire(*response.Node)
		if err != nil {
			return state, err
		}
		state.Root = &node
	}
	return state, state.Validate()
}
