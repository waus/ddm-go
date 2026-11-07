package p2p

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/waus/ddm-go/pkg/proto"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func (s *Server) handleStream(stream network.Stream) {
	logger := slog.With(
		"component", "sync_source_p2p",
		"peer_id", stream.Conn().RemotePeer().String(),
		"protocol_id", string(ProtocolID),
	)
	logger.Debug("p2p rpc stream accepted")

	requestRaw, err := readRPCFrame(stream, syncSourceRPCReadDeadline, maxSyncSourceRPCFrameBytes)
	if err != nil {
		logger.Warn("read rpc request failed", "error", err)
		_ = stream.Reset()
		return
	}

	request, err := decodeRPCRequest(requestRaw)
	if err != nil {
		logger.Debug("p2p rpc request decode failed", "error", err)
		_ = writeRPCFrame(stream, encodeRPCResponse(rpcResponse{Status: rpcStatusBadRequest, Error: err.Error()}), syncSourceRPCWriteDeadline, maxSyncSourceRPCFrameBytes)
		_ = stream.Close()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), syncSourceRPCRequestTimeout)
	defer cancel()
	response := s.handleRequest(ctx, stream.Conn().RemotePeer(), stream.Conn().RemoteMultiaddr(), request)
	if err := writeRPCFrame(stream, encodeRPCResponse(response), syncSourceRPCWriteDeadline, maxSyncSourceRPCFrameBytes); err != nil {
		logger.Warn("write rpc response failed", "error", err)
		_ = stream.Reset()
		return
	}
	logger.Debug("p2p rpc response written", "rpc_method", request.Method, "status", response.Status, "peer_count", len(response.Peers))
	_ = stream.Close()
}

func (s *Server) handleRequest(ctx context.Context, caller peer.ID, callerAddr ma.Multiaddr, request rpcRequest) rpcResponse {
	logger := slog.With(
		"component", "sync_source_p2p",
		"caller_peer_id", caller.String(),
		"rpc_method", request.Method,
		"caller_addr", multiaddrString(callerAddr),
	)
	switch request.Method {
	case rpcMethodGetConfigs:
		configs, err := s.source.GetConfigs(ctx)
		if err != nil {
			logger.Debug("p2p rpc get configs failed", "error", err)
			return rpcResponseFromError(err)
		}
		response := rpcResponse{
			Status:  rpcStatusOK,
			Configs: make([][]byte, 0, len(configs)),
		}
		for _, config := range configs {
			response.Configs = append(response.Configs, config.Bytes())
		}
		return response
	case rpcMethodGetSyncBlobs:
		if len(request.SyncBlobID) > maxSyncBlobLookupRequestIDs {
			logger.Debug("p2p rpc get sync blobs rejected", "reason", "too_many_ids", "id_count", len(request.SyncBlobID))
			return rpcResponse{Status: rpcStatusBadRequest, Error: fmt.Sprintf("too many ids, max %d", maxSyncBlobLookupRequestIDs)}
		}
		ids, err := syncBlobIDsFromWire(request.SyncBlobID)
		if err != nil {
			logger.Debug("p2p rpc get sync blobs rejected", "reason", "bad_ids", "error", err)
			return rpcResponse{Status: rpcStatusBadRequest, Error: err.Error()}
		}
		blobs, err := s.source.GetSyncBlobs(ctx, ids)
		if err != nil {
			logger.Debug("p2p rpc get sync blobs failed", "id_count", len(ids), "error", err)
			return rpcResponseFromError(err)
		}
		if len(blobs) != len(ids) {
			logger.Debug("p2p rpc get sync blobs failed", "reason", "response_size_mismatch", "id_count", len(ids), "blob_count", len(blobs))
			return rpcResponse{Status: rpcStatusInternal, Error: "lookup response size does not match request size"}
		}
		response := rpcResponse{
			Status: rpcStatusOK,
			Blobs:  make([]rpcBlobResult, 0, len(ids)),
		}
		responseSize := 0
		for idx, id := range ids {
			item := rpcBlobResult{ID: id.Bytes()}
			blob := blobs[idx]
			if blob != nil {
				if blob.ID != id {
					logger.Debug("p2p rpc get sync blobs failed", "reason", "response_id_mismatch")
					return rpcResponse{Status: rpcStatusInternal, Error: "lookup response item id does not match request id"}
				}
				if len(blob.Payload) > maxSyncBlobLookupPayloadBytes {
					logger.Debug("p2p rpc get sync blobs rejected", "reason", "payload_too_large", "payload_bytes", len(blob.Payload))
					return rpcResponse{Status: rpcStatusBadRequest, Error: "lookup payload exceeds maximum supported size"}
				}
				responseSize += len(item.ID) + len(blob.Payload)
				if responseSize > maxSyncBlobLookupResponseBytes {
					logger.Debug("p2p rpc get sync blobs rejected", "reason", "response_too_large", "response_bytes", responseSize)
					return rpcResponse{Status: rpcStatusBadRequest, Error: "lookup response exceeds maximum supported size"}
				}
				item.Payload = append([]byte(nil), blob.Payload...)
			}
			response.Blobs = append(response.Blobs, item)
		}
		return response
	case RPCMethodGetState:
		state, err := proto.ReadSyncState(ctx, s.source)
		if err != nil {
			return rpcResponseFromError(err)
		}
		response := rpcResponse{Status: rpcStatusOK, Coverage: make([]string, 0, len(state.Coverage))}
		for _, p := range state.Coverage {
			response.Coverage = append(response.Coverage, string(p))
		}
		if state.Root != nil {
			node, err := messageIndexNodeToWire(*state.Root)
			if err != nil {
				return rpcResponseFromError(err)
			}
			response.Node = &node
		}
		return response
	case rpcMethodGetRoot:
		s.upsertRequestingPeer(caller, callerAddr)
		node, err := s.source.GetMessageIndexRoot(ctx)
		if err != nil {
			logger.Debug("p2p rpc get root failed", "error", err)
			return rpcResponseFromError(err)
		}
		if node == nil {
			return rpcResponse{Status: rpcStatusOK}
		}
		wireNode, err := messageIndexNodeToWire(*node)
		if err != nil {
			logger.Debug("p2p rpc get root failed", "reason", "encode_failed", "error", err)
			return rpcResponse{Status: rpcStatusInternal, Error: "internal server error"}
		}
		return rpcResponse{Status: rpcStatusOK, Node: &wireNode}
	case rpcMethodGetNode:
		id, err := messageIndexNodeIDFromBytes(request.NodeID)
		if err != nil {
			logger.Debug("p2p rpc get node rejected", "reason", "bad_node_id", "error", err)
			return rpcResponse{Status: rpcStatusBadRequest, Error: err.Error()}
		}
		node, err := s.source.GetMessageIndexNode(ctx, id)
		if err != nil {
			logger.Debug("p2p rpc get node failed", "node_id", id.Hex(), "error", err)
			return rpcResponseFromError(err)
		}
		if node == nil {
			return rpcResponse{Status: rpcStatusOK}
		}
		wireNode, err := messageIndexNodeToWire(*node)
		if err != nil {
			logger.Debug("p2p rpc get node failed", "node_id", id.Hex(), "reason", "encode_failed", "error", err)
			return rpcResponse{Status: rpcStatusInternal, Error: "internal server error"}
		}
		return rpcResponse{Status: rpcStatusOK, Node: &wireNode}
	case rpcMethodGetDiscoveryPeers:
		peers := filterPeerAddrsExcludingID(s.discoveryPeers(), caller)
		logger.Debug("p2p rpc peer exchange served", "peer_count", len(peers))
		return rpcResponse{
			Status: rpcStatusOK,
			Peers:  append([]string(nil), peers...),
		}
	case rpcMethodPushBlob:
		id, err := syncBlobIDFromBytes(request.BlobID)
		if err != nil {
			logger.Debug("p2p rpc push blob rejected", "reason", "bad_blob_id", "error", err)
			return rpcResponse{Status: rpcStatusBadRequest, Error: err.Error()}
		}
		if err := s.source.Push(ctx, proto.SyncBlob{
			ID:      id,
			Payload: append([]byte(nil), request.Blob...),
		}); err != nil {
			logger.Debug("p2p rpc push blob failed", "blob_id", id.Hex(), "payload_bytes", len(request.Blob), "error", err)
			return rpcResponseFromError(err)
		}
		return rpcResponse{Status: rpcStatusOK}
	default:
		logger.Debug("p2p rpc request rejected", "reason", "unsupported_method")
		return rpcResponse{Status: rpcStatusBadRequest, Error: fmt.Sprintf("unsupported rpc method: %d", request.Method)}
	}
}

func (s *Server) upsertRequestingPeer(caller peer.ID, callerAddr ma.Multiaddr) {
	if caller == "" {
		slog.Debug("p2p requesting peer upsert skipped", "component", "sync_source_p2p", "reason", "empty_peer_id")
		return
	}
	s.mu.Lock()
	h := s.host
	s.mu.Unlock()
	if h == nil {
		slog.Debug("p2p requesting peer upsert skipped", "component", "sync_source_p2p", "peer_id", caller.String(), "reason", "host_not_running")
		return
	}
	addrs := filterAddrsExcludingExact(h.Peerstore().Addrs(caller), callerAddr)
	if len(addrs) == 0 {
		slog.Debug("p2p requesting peer upsert skipped", "component", "sync_source_p2p", "peer_id", caller.String(), "reason", "no_peerstore_addresses")
		return
	}
	preferredAddr := selectPreferredAddr(addrs)
	slog.Debug(
		"p2p requesting peer upsert started",
		"component", "sync_source_p2p",
		"peer_id", caller.String(),
		"addr_count", len(addrs),
		"caller_addr", multiaddrString(callerAddr),
		"preferred_addr", multiaddrString(preferredAddr),
	)
	s.discovered.upsert(peer.AddrInfo{
		ID:    caller,
		Addrs: append([]ma.Multiaddr(nil), addrs...),
	}, time.Now().UTC())
	if preferredAddr != nil {
		s.discovered.markHealthy(caller, preferredAddr, time.Now().UTC())
	}
	slog.Debug(
		"p2p requesting peer upsert completed",
		"component", "sync_source_p2p",
		"peer_id", caller.String(),
		"addr_count", len(addrs),
		"marked_reachable", preferredAddr != nil,
	)
}

func filterAddrsExcludingExact(addrs []ma.Multiaddr, excluded ma.Multiaddr) []ma.Multiaddr {
	if excluded == nil || len(addrs) == 0 {
		return mergeUniqueAddrs(nil, addrs)
	}
	filtered := make([]ma.Multiaddr, 0, len(addrs))
	excludedString := excluded.String()
	for _, addr := range addrs {
		if addr == nil || addr.String() == excludedString {
			continue
		}
		filtered = append(filtered, addr)
	}
	return mergeUniqueAddrs(nil, filtered)
}
