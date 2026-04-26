package p2p

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"time"

	"github.com/waus/ddm-go/pkg/proto"

	"crypto/sha256"
	"encoding/hex"

	"github.com/fxamacker/cbor/v2"
)

func encodeRPCRequest(request rpcRequest) []byte {
	payload, err := rpcCBOREncMode.Marshal(request)
	if err != nil {
		panic(fmt.Sprintf("marshal rpc request: %v", err))
	}
	return payload
}

func decodeRPCRequest(payload []byte) (rpcRequest, error) {
	var request rpcRequest
	rest, err := rpcCBORDecMode.UnmarshalFirst(payload, &request)
	if err != nil {
		return rpcRequest{}, fmt.Errorf("decode rpc request: %w", err)
	}
	if len(rest) != 0 {
		return rpcRequest{}, fmt.Errorf("rpc request has %d trailing bytes", len(rest))
	}
	return request, nil
}

func encodeRPCResponse(response rpcResponse) []byte {
	payload, err := rpcCBOREncMode.Marshal(response)
	if err != nil {
		panic(fmt.Sprintf("marshal rpc response: %v", err))
	}
	return payload
}

func decodeRPCResponse(payload []byte) (rpcResponse, error) {
	var response rpcResponse
	rest, err := rpcCBORDecMode.UnmarshalFirst(payload, &response)
	if err != nil {
		return rpcResponse{}, fmt.Errorf("decode rpc response: %w", err)
	}
	if len(rest) != 0 {
		return rpcResponse{}, fmt.Errorf("rpc response has %d trailing bytes", len(rest))
	}
	return response, nil
}

func rpcResponseFromError(err error) rpcResponse {
	if errors.Is(err, proto.ErrSyncSourceUnavailable) {
		return rpcResponse{Status: rpcStatusUnavailable, Error: proto.ErrSyncSourceUnavailable.Error()}
	}
	return rpcResponse{Status: rpcStatusInternal, Error: "internal server error"}
}

func syncBlobIDsFromWire(rawIDs [][]byte) ([]proto.SyncBlobID, error) {
	ids := make([]proto.SyncBlobID, 0, len(rawIDs))
	for idx, rawID := range rawIDs {
		id, err := syncBlobIDFromBytes(rawID)
		if err != nil {
			return nil, fmt.Errorf("parse lookup id at index %d: %w", idx, err)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func syncBlobIDFromBytes(raw []byte) (proto.SyncBlobID, error) {
	if len(raw) != proto.SyncBlobIDSize {
		return proto.SyncBlobID{}, fmt.Errorf("sync blob id must be %d bytes, got %d", proto.SyncBlobIDSize, len(raw))
	}
	var id proto.SyncBlobID
	copy(id[:], raw)
	return id, nil
}

func messageIndexNodeIDFromBytes(raw []byte) (proto.MessageIndexNodeID, error) {
	return (proto.MessageIndexNodeID{}).FromBytes(raw)
}

func messageIndexNodeToWire(node proto.MessageIndexNode) (rpcMessageIndexNode, error) {
	if err := node.Validate(); err != nil {
		return rpcMessageIndexNode{}, fmt.Errorf("validate message index node: %w", err)
	}
	if node.Leaf != nil {
		return rpcMessageIndexNode{
			Leaf: &rpcMessageIndexLeaf{
				SyncBlobID: node.Leaf.SyncBlobID.Bytes(),
				TTL:        node.Leaf.TTL,
			},
		}, nil
	}
	if node.Branch == nil {
		return rpcMessageIndexNode{}, fmt.Errorf("message index node has no variant")
	}
	childrenIDs := make([][]byte, messageIndexBranchChildrenSlots)
	for idx, childID := range node.Branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		childrenIDs[idx] = childID.Bytes()
	}
	return rpcMessageIndexNode{
		Branch: &rpcMessageIndexBranch{
			Prefix:        node.Branch.Prefix,
			ChildrenCount: node.Branch.ChildrenCount,
			MinTTL:        node.Branch.MinTTL,
			MaxTTL:        node.Branch.MaxTTL,
			ChildrenIDs:   childrenIDs,
		},
	}, nil
}

func messageIndexNodeFromWire(node rpcMessageIndexNode) (proto.MessageIndexNode, error) {
	switch {
	case node.Leaf != nil && node.Branch != nil:
		return proto.MessageIndexNode{}, fmt.Errorf("message index node has both leaf and branch variants")
	case node.Leaf != nil:
		syncBlobID, err := syncBlobIDFromBytes(node.Leaf.SyncBlobID)
		if err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("parse message index leaf sync blob id: %w", err)
		}
		out := proto.MessageIndexNode{
			Leaf: &proto.MessageIndexLeaf{
				SyncBlobID: syncBlobID,
				TTL:        node.Leaf.TTL,
			},
		}
		if err := out.Validate(); err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("validate message index node: %w", err)
		}
		return out, nil
	case node.Branch != nil:
		if len(node.Branch.ChildrenIDs) != messageIndexBranchChildrenSlots {
			return proto.MessageIndexNode{}, fmt.Errorf("message index branch has %d children, want %d", len(node.Branch.ChildrenIDs), messageIndexBranchChildrenSlots)
		}
		var children [messageIndexBranchChildrenSlots]*proto.MessageIndexNodeID
		for idx, childID := range node.Branch.ChildrenIDs {
			if childID == nil {
				continue
			}
			parsedID, err := messageIndexNodeIDFromBytes(childID)
			if err != nil {
				return proto.MessageIndexNode{}, fmt.Errorf("parse branch child %d: %w", idx, err)
			}
			parsedCopy := parsedID
			children[idx] = &parsedCopy
		}
		out := proto.MessageIndexNode{
			Branch: &proto.MessageIndexBranch{
				Prefix:        node.Branch.Prefix,
				ChildrenCount: node.Branch.ChildrenCount,
				MinTTL:        node.Branch.MinTTL,
				MaxTTL:        node.Branch.MaxTTL,
				ChildrenIDs:   children,
			},
		}
		if err := out.Validate(); err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("validate message index node: %w", err)
		}
		return out, nil
	default:
		return proto.MessageIndexNode{}, fmt.Errorf("message index node has no variant")
	}
}

func mustRPCCBOREncMode() cbor.EncMode {
	mode, err := cbor.CanonicalEncOptions().EncMode()
	if err != nil {
		panic(fmt.Sprintf("create rpc cbor enc mode: %v", err))
	}
	return mode
}

func mustRPCCBORDecMode() cbor.DecMode {
	mode, err := cbor.DecOptions{
		DupMapKey:        cbor.DupMapKeyEnforcedAPF,
		IndefLength:      cbor.IndefLengthForbidden,
		MaxNestedLevels:  24,
		MaxArrayElements: 16384,
		MaxMapPairs:      64,
	}.DecMode()
	if err != nil {
		panic(fmt.Sprintf("create rpc cbor dec mode: %v", err))
	}
	return mode
}

func hashDiscoveryNamespace(namespace string) string {
	sum := sha256.Sum256([]byte(namespace))
	return hex.EncodeToString(sum[:])
}

func mustParseDiscoveryDeniedRanges(raw []string) []netip.Prefix {
	out := make([]netip.Prefix, 0, len(raw))
	for _, item := range raw {
		prefix, err := netip.ParsePrefix(item)
		if err != nil {
			panic(fmt.Sprintf("parse discovery denied range %q: %v", item, err))
		}
		out = append(out, prefix)
	}
	return out
}

func readRPCFrame(reader io.Reader, deadline time.Duration, maxBytes int) ([]byte, error) {
	if stream, ok := reader.(interface{ SetReadDeadline(time.Time) error }); ok {
		_ = stream.SetReadDeadline(time.Now().Add(deadline))
	}

	var header [4]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 {
		return nil, fmt.Errorf("rpc frame must not be empty")
	}
	if size > uint32(maxBytes) {
		return nil, fmt.Errorf("rpc frame exceeds limit: got %d bytes, max %d", size, maxBytes)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func writeRPCFrame(writer io.Writer, payload []byte, deadline time.Duration, maxBytes int) error {
	if len(payload) == 0 {
		return fmt.Errorf("rpc frame must not be empty")
	}
	if len(payload) > maxBytes {
		return fmt.Errorf("rpc frame exceeds limit: got %d bytes, max %d", len(payload), maxBytes)
	}
	if stream, ok := writer.(interface{ SetWriteDeadline(time.Time) error }); ok {
		_ = stream.SetWriteDeadline(time.Now().Add(deadline))
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := writer.Write(header[:]); err != nil {
		return err
	}
	_, err := writer.Write(payload)
	return err
}
