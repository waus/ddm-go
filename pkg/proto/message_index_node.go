package proto

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/fxamacker/cbor/v2"
)

// MessageIndexNode is the wire-format message-index node.
//
// Exactly one variant must be present.
type MessageIndexNode struct {
	Leaf   *MessageIndexLeaf
	Branch *MessageIndexBranch
}

// MessageIndexLeaf is a terminal message-index node payload.
type MessageIndexLeaf struct {
	SyncBlobID SyncBlobID
	TTL        uint32
}

// MessageIndexBranch is a branch message-index node payload.
type MessageIndexBranch struct {
	Prefix        string
	ChildrenCount uint32
	MinTTL        uint32
	MaxTTL        uint32
	ChildrenIDs   [messageIndexChildSlotCount]*MessageIndexNodeID
}

func (n MessageIndexNode) String() string {
	switch {
	case n.Leaf != nil:
		hash := n.Hash()
		return fmt.Sprintf(
			"MessageIndexNode{leaf sync_blob_id:%s ttl:%d hash:%s}",
			n.Leaf.SyncBlobID.Hex(),
			n.Leaf.TTL,
			hex.EncodeToString(hash[:]),
		)
	case n.Branch != nil:
		hash := n.Hash()
		childSlots := 0
		for _, childID := range n.Branch.ChildrenIDs {
			if childID != nil {
				childSlots++
			}
		}
		return fmt.Sprintf(
			"MessageIndexNode{branch prefix:%q children_count:%d min_ttl:%d max_ttl:%d child_slots:%d hash:%s}",
			n.Branch.Prefix,
			n.Branch.ChildrenCount,
			n.Branch.MinTTL,
			n.Branch.MaxTTL,
			childSlots,
			hex.EncodeToString(hash[:]),
		)
	default:
		return "MessageIndexNode{invalid empty variant}"
	}
}

// Validate checks the wire-format invariants of the message-index node.
func (n MessageIndexNode) Validate() error {
	switch {
	case n.Leaf == nil && n.Branch == nil:
		return fmt.Errorf("message index node must contain exactly one variant")
	case n.Leaf != nil && n.Branch != nil:
		return fmt.Errorf("message index node must not contain both leaf and branch variants")
	case n.Leaf != nil:
		return nil
	default:
		return validateMessageIndexBranch(*n.Branch)
	}
}

// Hash returns the structural reference hash of the node.
//
// Leaves hash their SyncBlobID bytes. Branches hash the ordered child node IDs.
func (n MessageIndexNode) Hash() MessageIndexNodeID {
	//we should verify nodes after creation or reading from source. not in the hashing moment
	if n.Leaf != nil {
		return MessageIndexNodeID(sha256.Sum256(n.Leaf.SyncBlobID[:]))
	}

	digest := sha256.New()
	for _, childID := range n.Branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		if _, err := digest.Write(childID[:]); err != nil {
			panic(fmt.Sprintf("hash message index node: %v", err))
		}
	}
	var sum MessageIndexNodeID
	copy(sum[:], digest.Sum(nil))
	return sum
}

// MarshalBinary serializes the wire-format node as deterministic CBOR.
func (n MessageIndexNode) MarshalBinary() []byte {
	if err := n.Validate(); err != nil {
		panic(fmt.Sprintf("marshal message index node: %v", err))
	}

	out, err := marshalDeterministicCBOR(n.toRawTag())
	if err != nil {
		panic(fmt.Sprintf("marshal message index node: %v", err))
	}
	return out
}

// FromBytes decodes a deterministic CBOR-encoded wire-format node.
func (n MessageIndexNode) FromBytes(data []byte) (MessageIndexNode, error) {
	var decoded cbor.RawTag
	if err := unmarshalDeterministicCBOR(data, &decoded); err != nil {
		return MessageIndexNode{}, err
	}
	out, err := messageIndexNodeFromRawTag(decoded)
	if err != nil {
		return MessageIndexNode{}, err
	}
	if err := out.Validate(); err != nil {
		return MessageIndexNode{}, err
	}
	return out, nil
}

func (n MessageIndexNode) toRawTag() cbor.RawTag {
	if n.Leaf != nil {
		content, err := marshalMessageIndexLeafPayload(*n.Leaf)
		if err != nil {
			panic(fmt.Sprintf("marshal message index leaf tag: %v", err))
		}
		return cbor.RawTag{
			Number:  messageIndexNodeLeafTagNum,
			Content: content,
		}
	}

	content, err := marshalMessageIndexBranchPayload(*n.Branch)
	if err != nil {
		panic(fmt.Sprintf("marshal message index branch tag: %v", err))
	}
	return cbor.RawTag{
		Number:  messageIndexNodeBranchTagNum,
		Content: content,
	}
}

func messageIndexNodeFromRawTag(encoded cbor.RawTag) (MessageIndexNode, error) {
	switch encoded.Number {
	case messageIndexNodeLeafTagNum:
		leaf, err := unmarshalMessageIndexLeafPayload(encoded.Content)
		if err != nil {
			return MessageIndexNode{}, fmt.Errorf("decode message index leaf tag: %w", err)
		}
		return MessageIndexNode{
			Leaf: &MessageIndexLeaf{
				SyncBlobID: leaf.SyncBlobID,
				TTL:        leaf.TTL,
			},
		}, nil
	case messageIndexNodeBranchTagNum:
		branch, err := unmarshalMessageIndexBranchPayload(encoded.Content)
		if err != nil {
			return MessageIndexNode{}, fmt.Errorf("decode message index branch tag: %w", err)
		}
		return MessageIndexNode{
			Branch: &MessageIndexBranch{
				Prefix:        branch.Prefix,
				ChildrenCount: branch.ChildrenCount,
				MinTTL:        branch.MinTTL,
				MaxTTL:        branch.MaxTTL,
				ChildrenIDs:   branch.ChildrenIDs,
			},
		}, nil
	default:
		return MessageIndexNode{}, fmt.Errorf(
			"unsupported message index node tag %d, want %d or %d",
			encoded.Number,
			messageIndexNodeBranchTagNum,
			messageIndexNodeLeafTagNum,
		)
	}
}

type messageIndexBranchWire struct {
	_             struct{} `cbor:",toarray"`
	Prefix        string
	ChildrenCount uint32
	MinTTL        uint32
	MaxTTL        uint32
	ChildrenIDs   [][]byte
}

func marshalMessageIndexLeafPayload(leaf MessageIndexLeaf) ([]byte, error) {
	return marshalDeterministicCBOR(struct {
		_          struct{} `cbor:",toarray"`
		SyncBlobID []byte
		TTL        uint32
	}{
		SyncBlobID: append([]byte(nil), leaf.SyncBlobID[:]...),
		TTL:        leaf.TTL,
	})
}

func unmarshalMessageIndexLeafPayload(content []byte) (MessageIndexLeaf, error) {
	var payload struct {
		_          struct{} `cbor:",toarray"`
		SyncBlobID []byte
		TTL        uint32
	}
	if err := unmarshalDeterministicCBOR(content, &payload); err != nil {
		return MessageIndexLeaf{}, err
	}
	if len(payload.SyncBlobID) != SyncBlobIDSize {
		return MessageIndexLeaf{}, fmt.Errorf("message index leaf sync blob id must be %d bytes, got %d", SyncBlobIDSize, len(payload.SyncBlobID))
	}
	var syncBlobID SyncBlobID
	copy(syncBlobID[:], payload.SyncBlobID)
	return MessageIndexLeaf{
		SyncBlobID: syncBlobID,
		TTL:        payload.TTL,
	}, nil
}

func marshalMessageIndexBranchPayload(branch MessageIndexBranch) ([]byte, error) {
	childrenIDs := make([][]byte, messageIndexChildSlotCount)
	for i, childID := range branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		childrenIDs[i] = append([]byte(nil), childID[:]...)
	}

	return marshalDeterministicCBOR(messageIndexBranchWire{
		Prefix:        branch.Prefix,
		ChildrenCount: branch.ChildrenCount,
		MinTTL:        branch.MinTTL,
		MaxTTL:        branch.MaxTTL,
		ChildrenIDs:   childrenIDs,
	})
}

func unmarshalMessageIndexBranchPayload(content []byte) (MessageIndexBranch, error) {
	var payload messageIndexBranchWire
	if err := unmarshalDeterministicCBOR(content, &payload); err != nil {
		return MessageIndexBranch{}, err
	}
	if len(payload.ChildrenIDs) != messageIndexChildSlotCount {
		return MessageIndexBranch{}, fmt.Errorf("message index branch must have %d child slots, got %d", messageIndexChildSlotCount, len(payload.ChildrenIDs))
	}

	var childrenIDs [messageIndexChildSlotCount]*MessageIndexNodeID
	for i, childIDBytes := range payload.ChildrenIDs {
		if len(childIDBytes) == 0 {
			continue
		}
		childID, err := (MessageIndexNodeID{}).FromBytes(childIDBytes)
		if err != nil {
			return MessageIndexBranch{}, fmt.Errorf("decode child id at slot %d: %w", i, err)
		}
		childIDCopy := childID
		childrenIDs[i] = &childIDCopy
	}

	return MessageIndexBranch{
		Prefix:        payload.Prefix,
		ChildrenCount: payload.ChildrenCount,
		MinTTL:        payload.MinTTL,
		MaxTTL:        payload.MaxTTL,
		ChildrenIDs:   childrenIDs,
	}, nil
}

func validateMessageIndexBranch(branch MessageIndexBranch) error {
	if err := validateMessageIndexPrefix(branch.Prefix); err != nil {
		return fmt.Errorf("validate branch prefix: %w", err)
	}

	directChildren := 0
	for _, childID := range branch.ChildrenIDs {
		if childID != nil {
			directChildren++
		}
	}
	if branch.ChildrenCount == 0 {
		if directChildren != 0 {
			return fmt.Errorf("message index branch with zero children count must not reference child ids")
		}
		if branch.MinTTL != 0 || branch.MaxTTL != 0 {
			return fmt.Errorf("message index branch with zero children count must have zero ttl bounds")
		}
		return nil
	}

	if directChildren == 0 {
		return fmt.Errorf("message index branch with children count must reference at least one child id")
	}
	if branch.ChildrenCount < uint32(directChildren) {
		return fmt.Errorf(
			"message index branch children count %d must cover at least %d direct children",
			branch.ChildrenCount,
			directChildren,
		)
	}
	if branch.MinTTL == 0 {
		return fmt.Errorf("message index branch min ttl must be non-zero when children are present")
	}
	if branch.MinTTL > branch.MaxTTL {
		return fmt.Errorf("message index branch min ttl %d must not exceed max ttl %d", branch.MinTTL, branch.MaxTTL)
	}
	return nil
}

func validateMessageIndexPrefix(prefix string) error {
	if err := validateNibbleString(prefix); err != nil {
		return err
	}
	if len(prefix) > SyncBlobIDSize*2 {
		return fmt.Errorf("prefix must be at most %d nibbles", SyncBlobIDSize*2)
	}
	return nil
}

func validateNibbleString(s string) error {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return fmt.Errorf("nibble string must contain only lowercase hex chars [0-9a-f]")
		}
	}
	return nil
}
