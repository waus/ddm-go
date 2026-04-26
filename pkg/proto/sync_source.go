package proto

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
)

// Source exposes the baseline pull-based synchronization contract.
//
// The baseline model has exactly one data source and one data receiver.
// Continuous streaming and other non-standard synchronization modes are out of
// scope for this interface.
type Source interface {
	// GetConfigs returns all config records that are active now or may
	// become active in the future. Results must be ordered by ascending seqno.
	//
	// Returned records cross a trust boundary and must be validated before use.
	GetConfigs(ctx context.Context) ([]ConfigRecord, error)

	// GetSyncBlobs loads blobs by ID. The returned slice must match the request
	// order and length, including duplicate requested IDs. Missing blobs are
	// represented by nil entries.
	GetSyncBlobs(ctx context.Context, ids []SyncBlobID) ([]*SyncBlob, error)

	// GetMessageIndexRoot returns the current root node of the message index
	// tree.
	GetMessageIndexRoot(ctx context.Context) (*MessageIndexNode, error)

	// GetMessageIndexNode loads one message-index node by its structural
	// reference hash. todo: check what every implementation return nil, nil for not found
	GetMessageIndexNode(ctx context.Context, id MessageIndexNodeID) (*MessageIndexNode, error)

	// Push sends a sync blob to the source.
	Push(ctx context.Context, blob SyncBlob) error

	//// NewBlobs returns a stream of new blobs
	//NewBlobs(ctx context.Context) (<-chan *SyncBlob, error)
}

// SyncBlobID is a typed sync-blob identifier.
//
// Value must use the canonical binary encoding.
type SyncBlobID [SyncBlobIDSize]byte

func (id SyncBlobID) Bytes() []byte {
	out := make([]byte, len(id))
	copy(out, id[:])
	return out
}

func (id SyncBlobID) Hex() string {
	return hex.EncodeToString(id[:])
}

func (id SyncBlobID) String() string {
	return id.Hex()
}

func ParseSyncBlobIDHex(value string) (SyncBlobID, error) {
	value = strings.TrimSpace(value)
	if len(value) != SyncBlobIDSize*2 {
		return SyncBlobID{}, fmt.Errorf("sync blob id hex must be exactly %d chars", SyncBlobIDSize*2)
	}
	raw, err := hex.DecodeString(value)
	if err != nil {
		return SyncBlobID{}, fmt.Errorf("decode sync blob id hex: %w", err)
	}
	var id SyncBlobID
	copy(id[:], raw)
	return id, nil
}

// SyncBlob is an encrypted transferable synchronization object.
type SyncBlob struct {
	ID      SyncBlobID
	Payload []byte
}

// NibblePath is a hexadecimal nibble string used as a logical key inside the
// copy-on-write augmented nibble tree.
//
// Values must use canonical lowercase ASCII hexadecimal characters `[0-9a-f]`.
type NibblePath string

// MessageIndexNodeID is a structural message-index node reference hash.
//
// Values must use the canonical binary SHA-256 reference hash chosen by the
// message-index format.
type MessageIndexNodeID [MessageIndexNodeIDSize]byte

func (id MessageIndexNodeID) FromBytes(data []byte) (MessageIndexNodeID, error) {
	if len(data) != MessageIndexNodeIDSize {
		return MessageIndexNodeID{}, fmt.Errorf("message index node id must be %d bytes, got %d", MessageIndexNodeIDSize, len(data))
	}
	var out MessageIndexNodeID
	copy(out[:], data)
	return out, nil
}

func (id MessageIndexNodeID) Bytes() []byte {
	out := make([]byte, len(id))
	copy(out, id[:])
	return out
}

func (id MessageIndexNodeID) Hex() string {
	return hex.EncodeToString(id[:])
}

func (id MessageIndexNodeID) String() string {
	return id.Hex()
}

func ParseMessageIndexNodeIDHex(value string) (MessageIndexNodeID, error) {
	value = strings.TrimSpace(value)
	if len(value) != MessageIndexNodeIDSize*2 {
		return MessageIndexNodeID{}, fmt.Errorf("message index node id hex must be exactly %d chars", MessageIndexNodeIDSize*2)
	}
	raw, err := hex.DecodeString(value)
	if err != nil {
		return MessageIndexNodeID{}, fmt.Errorf("decode message index node id hex: %w", err)
	}
	return (MessageIndexNodeID{}).FromBytes(raw)
}
