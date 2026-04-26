package model

import (
	"crypto/sha256"
	"encoding/hex"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func TestMessageIndexNodeAddSingleBlob(t *testing.T) {
	t.Parallel()

	id := mustSyncBlobIDFromHex(t, strings.Repeat("01", proto.SyncBlobIDSize))

	root, err := addMessageIndexNode(nil, id.Hex(), 3600)
	if err != nil {
		t.Fatalf("add blob: %v", err)
	}

	if root.Prefix() != "" {
		t.Fatalf("prefix = %q, want empty", root.Prefix())
	}
	if root.ChildrenCount() != 1 {
		t.Fatalf("children count = %d, want 1", root.ChildrenCount())
	}
	if root.MinChildTTL() != 3600 {
		t.Fatalf("min child ttl = %d, want 3600", root.MinChildTTL())
	}
	if root.MaxChildTTL() != 3600 {
		t.Fatalf("max child ttl = %d, want 3600", root.MaxChildTTL())
	}

	child, ok := root.Child(0)
	if !ok {
		t.Fatal("expected child in slot 0")
	}
	if got := child.prefix; got != id.Hex() {
		t.Fatalf("leaf prefix = %q, want %q", got, id.Hex())
	}
	if got := child.MinChildTTL(); got != 3600 {
		t.Fatalf("leaf ttl = %d, want %d", got, 3600)
	}
	if got := child.MaxChildTTL(); got != 3600 {
		t.Fatalf("leaf ttl = %d, want %d", got, 3600)
	}
	if got, want := child.Hash(), proto.MessageIndexNodeID(sha256.Sum256(id[:])); got != want {
		t.Fatalf("leaf hash = %x, want %x", got, want)
	}
	if got, want := root.Hash(), hashMessageIndexNodeChildren(child.Hash()); got != want {
		t.Fatalf("root hash = %x, want %x", got, want)
	}

	wire, err := root.Proto()
	if err != nil {
		t.Fatalf("convert to proto: %v", err)
	}
	if wire.Branch == nil {
		t.Fatal("expected branch wire node")
	}
	if wire.Branch.ChildrenIDs[0] == nil || *wire.Branch.ChildrenIDs[0] != child.Hash() {
		t.Fatal("wire child id mismatch in slot 0")
	}
}

func TestMessageIndexNodeAddSplitsCompressedChild(t *testing.T) {
	t.Parallel()

	idA := mustSyncBlobIDFromHex(t, "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef01")
	idB := mustSyncBlobIDFromHex(t, "abcfef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef01")

	root, err := addMessageIndexNode(nil, idA.Hex(), 10)
	if err != nil {
		t.Fatalf("add first blob: %v", err)
	}
	root, err = addMessageIndexNode(root, idB.Hex(), 20)
	if err != nil {
		t.Fatalf("add second blob: %v", err)
	}

	if root.ChildrenCount() != 2 {
		t.Fatalf("children count = %d, want 2", root.ChildrenCount())
	}
	if root.MinChildTTL() != 10 {
		t.Fatalf("min child ttl = %d, want 10", root.MinChildTTL())
	}
	if root.MaxChildTTL() != 20 {
		t.Fatalf("max child ttl = %d, want 20", root.MaxChildTTL())
	}

	child, ok := root.Child(10)
	if !ok {
		t.Fatal("expected child in slot a")
	}
	if child.Prefix() != "abc" {
		t.Fatalf("split prefix = %q, want %q", child.Prefix(), "abc")
	}
	if child.ChildrenCount() != 2 {
		t.Fatalf("split children count = %d, want 2", child.ChildrenCount())
	}
	branchD, ok := child.Child(13)
	if !ok {
		t.Fatal("expected original branch in slot d")
	}
	branchF, ok := child.Child(15)
	if !ok {
		t.Fatal("expected new branch in slot f")
	}
	if branchD.MinChildTTL() != 10 || branchD.MaxChildTTL() != 10 {
		t.Fatalf("original leaf ttl bounds = %d..%d, want 10..10", branchD.MinChildTTL(), branchD.MaxChildTTL())
	}
	if branchF.MinChildTTL() != 20 || branchF.MaxChildTTL() != 20 {
		t.Fatalf("new leaf ttl bounds = %d..%d, want 20..20", branchF.MinChildTTL(), branchF.MaxChildTTL())
	}
	if got, want := child.Hash(), hashMessageIndexNodeChildren(branchD.Hash(), branchF.Hash()); got != want {
		t.Fatalf("split branch hash = %x, want %x", got, want)
	}
	if got, want := root.Hash(), hashMessageIndexNodeChildren(child.Hash()); got != want {
		t.Fatalf("root hash = %x, want %x", got, want)
	}
}

func TestMessageIndexNodeAddSameBlobKeepsStableTree(t *testing.T) {
	t.Parallel()

	id := mustSyncBlobIDFromHex(t, strings.Repeat("ab", proto.SyncBlobIDSize))
	root, err := addMessageIndexNode(nil, id.Hex(), 99)
	if err != nil {
		t.Fatalf("add blob: %v", err)
	}
	initialHash := root.Hash()

	root, err = addMessageIndexNode(root, id.Hex(), 99)
	if err != nil {
		t.Fatalf("add duplicate blob: %v", err)
	}

	if root.ChildrenCount() != 1 {
		t.Fatalf("children count = %d, want 1", root.ChildrenCount())
	}
	if root.Hash() != initialHash {
		t.Fatalf("hash changed after duplicate add")
	}
}

func TestMessageIndexNodeCollectExpiredGarbageRemovesExpiredLeaves(t *testing.T) {
	t.Parallel()

	idA := mustSyncBlobIDFromHex(t, "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef01")
	idB := mustSyncBlobIDFromHex(t, "abcfef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef01")

	root, err := addMessageIndexNode(nil, idA.Hex(), 10)
	if err != nil {
		t.Fatalf("add first blob: %v", err)
	}
	root, err = addMessageIndexNode(root, idB.Hex(), 20)
	if err != nil {
		t.Fatalf("add second blob: %v", err)
	}

	root, err = collectExpiredMessageIndexGarbage(root, 10)
	if err != nil {
		t.Fatalf("collect expired garbage: %v", err)
	}

	if root.ChildrenCount() != 1 {
		t.Fatalf("children count = %d, want 1", root.ChildrenCount())
	}
	if root.MinChildTTL() != 20 || root.MaxChildTTL() != 20 {
		t.Fatalf("ttl bounds = %d..%d, want 20..20", root.MinChildTTL(), root.MaxChildTTL())
	}
	if root.Prefix() != idB.Hex() {
		t.Fatalf("root prefix = %q, want %q", root.Prefix(), idB.Hex())
	}
	if _, ok := root.Child(10); ok {
		t.Fatalf("expected root to be leaf after collapse, got branch child in slot 10")
	}
	if got, want := root.Hash(), proto.MessageIndexNodeID(sha256.Sum256(idB[:])); got != want {
		t.Fatalf("root hash = %x, want %x", got, want)
	}
}

func TestMessageIndexNodeCollectExpiredGarbageCollapsesUnaryBranchWithRemainingSubtree(t *testing.T) {
	t.Parallel()

	idKeepA := mustSyncBlobIDFromHex(t, "ac"+strings.Repeat("00", 34)+"01")
	idKeepB := mustSyncBlobIDFromHex(t, "ac"+strings.Repeat("10", 1)+strings.Repeat("00", 33)+"01")
	idExpired := mustSyncBlobIDFromHex(t, "ad"+strings.Repeat("00", 34)+"01")

	root, err := addMessageIndexNode(nil, idKeepA.Hex(), 20)
	if err != nil {
		t.Fatalf("add first kept blob: %v", err)
	}
	root, err = addMessageIndexNode(root, idKeepB.Hex(), 30)
	if err != nil {
		t.Fatalf("add second kept blob: %v", err)
	}
	root, err = addMessageIndexNode(root, idExpired.Hex(), 5)
	if err != nil {
		t.Fatalf("add expired blob: %v", err)
	}

	root, err = collectExpiredMessageIndexGarbage(root, 10)
	if err != nil {
		t.Fatalf("collect expired garbage: %v", err)
	}

	if root.MinChildTTL() != 20 || root.MaxChildTTL() != 30 {
		t.Fatalf("ttl bounds = %d..%d, want 20..30", root.MinChildTTL(), root.MaxChildTTL())
	}

	if root.Prefix() != "ac" {
		t.Fatalf("collapsed root prefix = %q, want %q", root.Prefix(), "ac")
	}
	child, ok := root.Child(0)
	if !ok {
		t.Fatal("expected collapsed root child in slot 0")
	}
	child2, ok := root.Child(1)
	if !ok {
		t.Fatal("expected collapsed root child in slot 1")
	}
	if got, want := root.ChildrenCount(), uint32(2); got != want {
		t.Fatalf("collapsed root child count = %d, want %d", got, want)
	}
	if got, want := child.MinChildTTL(), uint32(20); got != want {
		t.Fatalf("left child ttl bounds = %d..%d, want %d..20", got, child.MaxChildTTL(), want)
	}
	if got, want := child2.MinChildTTL(), uint32(30); got != want {
		t.Fatalf("right child ttl bounds = %d..%d, want %d..30", got, child2.MaxChildTTL(), want)
	}
	if got, want := root.Hash(), hashMessageIndexNodeChildren(child.Hash(), child2.Hash()); got != want {
		t.Fatalf("root hash = %x, want %x", got, want)
	}
}

func TestMessageIndexNodeCollectExpiredGarbageRemovesAll(t *testing.T) {
	t.Parallel()

	id := mustSyncBlobIDFromHex(t, strings.Repeat("10", proto.SyncBlobIDSize))
	root, err := addMessageIndexNode(nil, id.Hex(), 42)
	if err != nil {
		t.Fatalf("add blob: %v", err)
	}

	root, err = collectExpiredMessageIndexGarbage(root, 100)
	if err != nil {
		t.Fatalf("collect expired garbage: %v", err)
	}

	if root.ChildrenCount() != 0 {
		t.Fatalf("children count = %d, want 0", root.ChildrenCount())
	}
	if root.MinChildTTL() != 0 {
		t.Fatalf("min child ttl = %d, want 0", root.MinChildTTL())
	}
	if root.MaxChildTTL() != 0 {
		t.Fatalf("max child ttl = %d, want 0", root.MaxChildTTL())
	}

	if _, err := root.Proto(); err != nil {
		t.Fatalf("convert to proto: %v", err)
	}
}

func TestMessageIndexNodeCollectExpiredGarbageKeepsAllWhenThresholdTooLow(t *testing.T) {
	t.Parallel()

	idA := mustSyncBlobIDFromHex(t, strings.Repeat("aa", proto.SyncBlobIDSize))
	idB := mustSyncBlobIDFromHex(t, strings.Repeat("bb", proto.SyncBlobIDSize))

	root, err := addMessageIndexNode(nil, idA.Hex(), 10)
	if err != nil {
		t.Fatalf("add first blob: %v", err)
	}

	root, err = addMessageIndexNode(root, idB.Hex(), 20)
	if err != nil {
		t.Fatalf("add second blob: %v", err)
	}
	initialHash := root.Hash()

	root, err = collectExpiredMessageIndexGarbage(root, 1)
	if err != nil {
		t.Fatalf("collect expired garbage: %v", err)
	}

	if root.ChildrenCount() != 2 {
		t.Fatalf("children count = %d, want 2", root.ChildrenCount())
	}
	if root.MinChildTTL() != 10 {
		t.Fatalf("min child ttl = %d, want 10", root.MinChildTTL())
	}
	if root.MaxChildTTL() != 20 {
		t.Fatalf("max child ttl = %d, want 20", root.MaxChildTTL())
	}
	if root.Hash() != initialHash {
		t.Fatalf("tree hash changed after no-op collection")
	}
}

func TestMessageIndexNodeCollectExpiredGarbageEquivalentToRebuild(t *testing.T) {
	t.Parallel()

	const (
		entriesCount = 10_000
		ttlThreshold = 500
	)
	seed := time.Now().UnixNano()
	rng := rand.New(rand.NewSource(seed))
	t.Log(seed)

	type ttlItem struct {
		id  proto.SyncBlobID
		ttl uint32
	}

	items := make([]ttlItem, 0, entriesCount)
	used := make(map[string]struct{}, entriesCount)
	for len(items) < entriesCount {
		var id proto.SyncBlobID
		if _, err := rng.Read(id[:]); err != nil {
			t.Fatalf("read random id bytes: %v", err)
		}

		hexID := id.Hex()
		if _, exists := used[hexID]; exists {
			continue
		}
		used[hexID] = struct{}{}

		var ttl uint32
		if rng.Intn(2) == 0 {
			ttl = uint32(rng.Intn(ttlThreshold) + 1)
		} else {
			ttl = uint32(rng.Intn(500) + ttlThreshold + 1)
		}
		items = append(items, ttlItem{id: id, ttl: ttl})
	}

	var root *messageIndexNode
	for _, item := range items {
		var err error
		root, err = addMessageIndexNode(root, item.id.Hex(), item.ttl)
		if err != nil {
			t.Fatalf("add blob %s: %v", item.id, err)
		}
	}

	root, err := collectExpiredMessageIndexGarbage(root, ttlThreshold)
	if err != nil {
		t.Fatalf("collect expired garbage: %v", err)
	}

	var rebuilt *messageIndexNode
	for _, item := range items {
		if item.ttl <= ttlThreshold {
			continue
		}
		rebuilt, err = addMessageIndexNode(rebuilt, item.id.Hex(), item.ttl)
		if err != nil {
			t.Fatalf("rebuild add blob %s: %v", item.id, err)
		}
	}
	if rebuilt == nil {
		rebuilt = newEmptyMessageIndexNode()
	}

	if root.Hash() != rebuilt.Hash() {
		t.Fatalf("root hash mismatch: gc=%x rebuilt=%x", root.Hash(), rebuilt.Hash())
	}
}

func TestMessageIndexNodeMarshalBinaryAndString(t *testing.T) {
	t.Parallel()

	id := mustSyncBlobIDFromHex(t, strings.Repeat("10", proto.SyncBlobIDSize))
	root, err := addMessageIndexNode(nil, id.Hex(), 42)
	if err != nil {
		t.Fatalf("add blob: %v", err)
	}

	wire, err := root.Proto()
	if err != nil {
		t.Fatalf("convert to proto: %v", err)
	}
	encoded := wire.MarshalBinary()
	if len(encoded) == 0 {
		t.Fatal("expected non-empty encoding")
	}

	child, ok := root.Child(1)
	if !ok {
		t.Fatal("expected child in slot 1")
	}
	if got, want := root.Hash(), hashMessageIndexNodeChildren(child.Hash()); got != want {
		t.Fatalf("hash = %x, want %x", got, want)
	}

	description := root.String()
	if !strings.Contains(description, "children_count:1") {
		t.Fatalf("unexpected string form: %s", description)
	}
	if !strings.Contains(description, "is_leaf:false") {
		t.Fatalf("unexpected string form: %s", description)
	}
	hash := root.Hash()
	if !strings.Contains(description, hex.EncodeToString(hash[:])) {
		t.Fatalf("string form does not include hash: %s", description)
	}
}

func mustSyncBlobIDFromHex(t *testing.T, value string) proto.SyncBlobID {
	t.Helper()

	raw, err := hex.DecodeString(value)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}
	if len(raw) != proto.SyncBlobIDSize {
		t.Fatalf("decoded length = %d, want %d", len(raw), proto.SyncBlobIDSize)
	}
	var id proto.SyncBlobID
	copy(id[:], raw)
	return id
}

func hashMessageIndexNodeChildren(children ...proto.MessageIndexNodeID) proto.MessageIndexNodeID {
	digest := sha256.New()
	for _, child := range children {
		if _, err := digest.Write(child[:]); err != nil {
			panic(err)
		}
	}
	var sum proto.MessageIndexNodeID
	copy(sum[:], digest.Sum(nil))
	return sum
}
