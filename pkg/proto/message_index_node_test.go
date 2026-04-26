package proto

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/fxamacker/cbor/v2"
)

func TestMessageIndexNodeLeafHash(t *testing.T) {
	t.Parallel()

	id := mustSyncBlobIDFromHex(t, strings.Repeat("01", SyncBlobIDSize))
	node := MessageIndexNode{
		Leaf: &MessageIndexLeaf{
			SyncBlobID: id,
			TTL:        3600,
		},
	}

	hash := node.Hash()
	if got, want := hash, MessageIndexNodeID(sha256.Sum256(id[:])); got != want {
		t.Fatalf("leaf hash = %x, want %x", got, want)
	}
}

func TestMessageIndexNodeMarshalBinaryUsesSemanticTag(t *testing.T) {
	t.Parallel()

	node := MessageIndexNode{
		Leaf: &MessageIndexLeaf{
			SyncBlobID: mustSyncBlobIDFromHex(t, strings.Repeat("01", SyncBlobIDSize)),
			TTL:        7,
		},
	}

	var raw cbor.RawTag
	if err := unmarshalDeterministicCBOR(node.MarshalBinary(), &raw); err != nil {
		t.Fatalf("decode raw tag: %v", err)
	}
	if got, want := raw.Number, messageIndexNodeLeafTagNum; got != want {
		t.Fatalf("tag number = %d, want %d", got, want)
	}
}

func TestMessageIndexNodeBranchMarshalBinaryRoundTrip(t *testing.T) {
	t.Parallel()

	childID := hashMessageIndexNodeChildren(MessageIndexNodeID{1}, MessageIndexNodeID{2})
	node := MessageIndexNode{
		Branch: &MessageIndexBranch{
			Prefix:        "abc",
			ChildrenCount: 2,
			MinTTL:        10,
			MaxTTL:        20,
			ChildrenIDs:   messageIndexChildIDs(10, childID),
		},
	}

	encoded := node.MarshalBinary()
	if len(encoded) == 0 {
		t.Fatal("expected non-empty encoding")
	}

	decoded, err := (MessageIndexNode{}).FromBytes(encoded)
	if err != nil {
		t.Fatalf("decode node: %v", err)
	}
	if decoded.Leaf != nil {
		t.Fatal("decoded branch unexpectedly contains leaf")
	}
	if decoded.Branch == nil {
		t.Fatal("decoded branch is nil")
	}
	if got, want := decoded.Branch.Prefix, "abc"; got != want {
		t.Fatalf("prefix = %q, want %q", got, want)
	}
	if got, want := decoded.Branch.ChildrenCount, uint32(2); got != want {
		t.Fatalf("children count = %d, want %d", got, want)
	}
	if decoded.Branch.ChildrenIDs[10] == nil || *decoded.Branch.ChildrenIDs[10] != childID {
		t.Fatal("decoded child id mismatch in slot a")
	}

	hash := decoded.Hash()
	if got, want := hash, hashMessageIndexNodeChildren(childID); got != want {
		t.Fatalf("branch hash = %x, want %x", got, want)
	}

	description := decoded.String()
	if !strings.Contains(description, `prefix:"abc"`) {
		t.Fatalf("unexpected string form: %s", description)
	}
	if !strings.Contains(description, hex.EncodeToString(hash[:])) {
		t.Fatalf("string form does not include hash: %s", description)
	}
}

func TestMessageIndexNodeValidateRejectsInvalidBranchSlots(t *testing.T) {
	t.Parallel()

	var emptyChildren [messageIndexChildSlotCount]*MessageIndexNodeID
	node := MessageIndexNode{
		Branch: &MessageIndexBranch{
			Prefix:        "",
			ChildrenCount: 1,
			MinTTL:        1,
			MaxTTL:        1,
			ChildrenIDs:   emptyChildren,
		},
	}

	err := node.Validate()
	if err == nil {
		t.Fatal("expected invalid child slot count error")
	}
	if !strings.Contains(err.Error(), "must reference at least one child id") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestMessageIndexNodeFromBytesRejectsWrongBranchChildrenSlotCount(t *testing.T) {
	t.Parallel()

	for _, childSlotCount := range []int{messageIndexChildSlotCount - 1, messageIndexChildSlotCount + 1} {
		childSlotCount := childSlotCount

		branchContent, err := marshalDeterministicCBOR(struct {
			_             struct{} `cbor:",toarray"`
			Prefix        string
			ChildrenCount uint32
			MinTTL        uint32
			MaxTTL        uint32
			ChildrenIDs   [][]byte
		}{
			Prefix:        "",
			ChildrenCount: 0,
			MinTTL:        0,
			MaxTTL:        0,
			ChildrenIDs:   make([][]byte, childSlotCount),
		})
		if err != nil {
			t.Fatalf("encode branch cbor: %v", err)
		}

		encoded, err := marshalDeterministicCBOR(cbor.RawTag{
			Number:  messageIndexNodeBranchTagNum,
			Content: branchContent,
		})
		if err != nil {
			t.Fatalf("encode tagged branch: %v", err)
		}

		_, err = (MessageIndexNode{}).FromBytes(encoded)
		if err == nil {
			t.Fatalf("expected invalid child slot count for %d slots", childSlotCount)
		}
		if !strings.Contains(err.Error(), "must have 16 child slots") {
			t.Fatalf("unexpected error for %d slots: %v", childSlotCount, err)
		}
	}
}

func TestMessageIndexNodeValidateRejectsChildrenCountBelowDirectChildren(t *testing.T) {
	t.Parallel()

	childA := MessageIndexNodeID{1}
	childB := MessageIndexNodeID{2}
	var children [messageIndexChildSlotCount]*MessageIndexNodeID
	children[1] = &childA
	children[2] = &childB

	node := MessageIndexNode{
		Branch: &MessageIndexBranch{
			Prefix:        "",
			ChildrenCount: 1,
			MinTTL:        1,
			MaxTTL:        1,
			ChildrenIDs:   children,
		},
	}

	err := node.Validate()
	if err == nil {
		t.Fatal("expected children count validation error")
	}
	if !strings.Contains(err.Error(), "direct children") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestMessageIndexNodeFromBytesRejectsUnknownTag(t *testing.T) {
	t.Parallel()

	encoded, err := marshalDeterministicCBOR(cbor.RawTag{
		Number:  99999,
		Content: []byte{0xf6},
	})
	if err != nil {
		t.Fatalf("encode invalid tag: %v", err)
	}

	_, err = (MessageIndexNode{}).FromBytes(encoded)
	if err == nil {
		t.Fatal("expected unknown tag error")
	}
	if !strings.Contains(err.Error(), "unsupported message index node tag") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func mustSyncBlobIDFromHex(t *testing.T, value string) SyncBlobID {
	t.Helper()

	raw, err := hex.DecodeString(value)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}
	if len(raw) != SyncBlobIDSize {
		t.Fatalf("decoded length = %d, want %d", len(raw), SyncBlobIDSize)
	}
	var id SyncBlobID
	copy(id[:], raw)
	return id
}

func messageIndexChildIDs(slot int, id MessageIndexNodeID) [messageIndexChildSlotCount]*MessageIndexNodeID {
	var children [messageIndexChildSlotCount]*MessageIndexNodeID
	childID := id
	children[slot] = &childID
	return children
}

func hashMessageIndexNodeChildren(children ...MessageIndexNodeID) MessageIndexNodeID {
	digest := sha256.New()
	for _, child := range children {
		if _, err := digest.Write(child[:]); err != nil {
			panic(err)
		}
	}
	var sum MessageIndexNodeID
	copy(sum[:], digest.Sum(nil))
	return sum
}
