package model

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

const testSyncPoolRootRetention = 10 * time.Minute

type syncPoolStorageStub struct {
	mu         sync.Mutex
	deleted    []proto.SyncBlobID
	attempted  []proto.SyncBlobID
	failCounts map[proto.SyncBlobID]int
}

func (s *syncPoolStorageStub) DeleteSyncBlobByID(ctx context.Context, blobID proto.SyncBlobID) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.attempted = append(s.attempted, blobID)
	if s.failCounts[blobID] > 0 {
		s.failCounts[blobID]--
		return errors.New("delete failed")
	}

	s.deleted = append(s.deleted, blobID)
	return nil
}

func (s *syncPoolStorageStub) Deleted() []proto.SyncBlobID {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]proto.SyncBlobID, len(s.deleted))
	copy(out, s.deleted)
	return out
}

func (s *syncPoolStorageStub) Attempts() []proto.SyncBlobID {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]proto.SyncBlobID, len(s.attempted))
	copy(out, s.attempted)
	return out
}

func TestSyncPoolExposesEmptyRootWithoutMessages(t *testing.T) {
	t.Parallel()

	pool := NewBlobsTree(nil, nil)
	t.Cleanup(pool.Close)

	root := pool.LatestRoot()
	if root.Node.Leaf != nil {
		t.Fatal("expected branch root")
	}
	if root.Node.Branch == nil {
		t.Fatal("expected branch payload")
	}
	if got := root.Node.Branch.ChildrenCount; got != 0 {
		t.Fatalf("children count = %d, want 0", got)
	}

	roots := pool.copyRoots()
	if len(roots) != 1 {
		t.Fatalf("roots len = %d, want 1", len(roots))
	}
	if got, want := roots[0].ID, root.ID; got != want {
		t.Fatalf("roots[0].id = %x, want %x", got, want)
	}

	storedRoot, ok := pool.Node(root.ID)
	if !ok {
		t.Fatal("expected empty root lookup by hash")
	}
	if got, want := storedRoot.Hash(), root.ID; got != want {
		t.Fatalf("empty root id = %x, want %x", got, want)
	}
}

func TestSyncPoolAddIndexesRootAndNodes(t *testing.T) {
	t.Parallel()

	pool := NewBlobsTree(nil, nil)
	t.Cleanup(pool.Close)

	id := mustSyncBlobIDFromHex(t, strings.Repeat("01", proto.SyncBlobIDSize))
	ttl := uint32(time.Now().Unix()) + 3600

	rootID, changed, err := pool.Add(id, ttl)
	if err != nil {
		t.Fatalf("add blob: %v", err)
	}
	if !changed {
		t.Fatal("expected root hash change")
	}

	roots := pool.copyRoots()
	if len(roots) != 2 {
		t.Fatalf("roots len = %d, want 2", len(roots))
	}
	if got, want := roots[len(roots)-1].ID, rootID; got != want {
		t.Fatalf("root id = %x, want %x", got, want)
	}

	rootEntries := liveSyncPoolRootEntriesForTest(pool)
	if got, want := len(rootEntries), 2; got != want {
		t.Fatalf("root entries len = %d, want %d", got, want)
	}
	if rootEntries[0].createdByAddingNode != nil {
		t.Fatal("expected empty root without add metadata")
	}
	if rootEntries[1].createdByAddingNode == nil {
		t.Fatal("expected root add metadata")
	}
	if got, want := rootEntries[1].createdByAddingNode.Prefix, strings.ToLower(id.Hex()); got != want {
		t.Fatalf("root add prefix = %q, want %q", got, want)
	}
	if got, want := rootEntries[1].createdByAddingNode.ExpiresAt, ttl; got != want {
		t.Fatalf("root add ttl = %d, want %d", got, want)
	}

	storedRoot, ok := pool.Node(rootID)
	if !ok {
		t.Fatal("expected root lookup by hash")
	}
	if got, want := storedRoot.Hash(), rootID; got != want {
		t.Fatalf("stored root id = %x, want %x", got, want)
	}

	childID, storedChild := mustChildNode(t, pool, storedRoot, 0)
	if got, want := childID, proto.MessageIndexNodeID(sha256.Sum256(id[:])); got != want {
		t.Fatalf("child id = %x, want %x", got, want)
	}
	if storedChild.Leaf == nil {
		t.Fatal("expected leaf child")
	}
	if got, want := storedChild.Leaf.SyncBlobID, id; got != want {
		t.Fatalf("leaf blob id = %s, want %s", got.Hex(), want.Hex())
	}
}

func TestSyncPoolAddDuplicateDoesNotAppendRoot(t *testing.T) {
	t.Parallel()

	pool := NewBlobsTree(nil, nil)
	t.Cleanup(pool.Close)

	id := mustSyncBlobIDFromHex(t, strings.Repeat("ab", proto.SyncBlobIDSize))
	ttl := uint32(time.Now().Unix()) + 3600

	firstRootID, changed, err := pool.Add(id, ttl)
	if err != nil {
		t.Fatalf("add first blob: %v", err)
	}
	if !changed {
		t.Fatal("expected first insert to change root")
	}

	secondRootID, changed, err := pool.Add(id, ttl)
	if err != nil {
		t.Fatalf("add duplicate blob: %v", err)
	}
	if changed {
		t.Fatal("expected duplicate insert to keep root hash")
	}
	if got, want := secondRootID, firstRootID; got != want {
		t.Fatalf("duplicate root id = %x, want %x", got, want)
	}

	roots := pool.copyRoots()
	if len(roots) != 2 {
		t.Fatalf("roots len = %d, want 2", len(roots))
	}
	rootEntries := liveSyncPoolRootEntriesForTest(pool)
	if got, want := len(rootEntries), 2; got != want {
		t.Fatalf("root entries len = %d, want %d", got, want)
	}
	if rootEntries[1].createdByAddingNode == nil {
		t.Fatal("expected first root add metadata")
	}
}

func TestSyncPoolWorkerCollectsExpiredRoot(t *testing.T) {
	t.Parallel()

	pool := NewBlobsTree(nil, nil)
	t.Cleanup(pool.Close)

	id := mustSyncBlobIDFromHex(t, strings.Repeat("cd", proto.SyncBlobIDSize))
	ttl := uint32(time.Now().Unix())

	initialRootID, changed, err := pool.Add(id, ttl)
	if err != nil {
		t.Fatalf("add blob: %v", err)
	}
	if !changed {
		t.Fatal("expected initial insert to change root")
	}

	deadline := time.Now().Add(blobStorageGcInterval * 2)
	for time.Now().Before(deadline) {
		roots := pool.copyRoots()
		if len(roots) >= 3 {
			latest := roots[len(roots)-1]
			if latest.Node.Branch == nil {
				t.Fatal("expected latest root branch")
			}
			if got, want := latest.Node.Branch.ChildrenCount, uint32(0); got != want {
				t.Fatalf("latest root children count = %d, want %d", got, want)
			}

			rootEntries := liveSyncPoolRootEntriesForTest(pool)
			if rootEntries[len(rootEntries)-1].createdByAddingNode != nil {
				t.Fatal("expected expired-garbage root to clear add metadata")
			}
			if got, want := roots[1].ID, initialRootID; got != want {
				t.Fatalf("initial root id = %x, want %x", got, want)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("timed out waiting for worker garbage collection")
}

func (p *BlobsTree) copyRoots() []blobsRootRecord {
	p.mu.RLock()
	defer p.mu.RUnlock()

	out := make([]blobsRootRecord, 0, p.liveRootsLenLocked())
	for _, root := range p.roots[p.rootsHead:] {
		out = append(out, snapshotBlobsRootRecord(root))
	}
	return out
}

func TestSyncPoolRootsRetainAddMetadataPerInsertedRoot(t *testing.T) {
	t.Parallel()

	pool := NewBlobsTree(nil, nil)
	t.Cleanup(pool.Close)

	idA := mustSyncBlobIDFromHex(t, strings.Repeat("01", proto.SyncBlobIDSize))
	idB := mustSyncBlobIDFromHex(t, strings.Repeat("02", proto.SyncBlobIDSize))
	ttl := uint32(time.Now().Unix()) + 3600

	firstRootID, changed, err := pool.Add(idA, ttl)
	if err != nil {
		t.Fatalf("add first blob: %v", err)
	}
	if !changed {
		t.Fatal("expected first insert to change root")
	}

	secondRootID, changed, err := pool.Add(idB, ttl)
	if err != nil {
		t.Fatalf("add second blob: %v", err)
	}
	if !changed {
		t.Fatal("expected second insert to change root")
	}

	rootEntries := liveSyncPoolRootEntriesForTest(pool)
	if got, want := len(rootEntries), 3; got != want {
		t.Fatalf("root entries len = %d, want %d", got, want)
	}
	if rootEntries[0].createdByAddingNode != nil {
		t.Fatal("expected empty root without add metadata")
	}
	if got, want := rootEntries[1].node.node.Hash(), firstRootID; got != want {
		t.Fatalf("first root id = %x, want %x", got, want)
	}
	if rootEntries[1].createdByAddingNode == nil {
		t.Fatal("expected first root add metadata")
	}
	if got, want := rootEntries[1].createdByAddingNode.Prefix, strings.ToLower(idA.Hex()); got != want {
		t.Fatalf("first root add prefix = %q, want %q", got, want)
	}
	if got, want := rootEntries[2].node.node.Hash(), secondRootID; got != want {
		t.Fatalf("second root id = %x, want %x", got, want)
	}
	if rootEntries[2].createdByAddingNode == nil {
		t.Fatal("expected second root add metadata")
	}
	if got, want := rootEntries[2].createdByAddingNode.Prefix, strings.ToLower(idB.Hex()); got != want {
		t.Fatalf("second root add prefix = %q, want %q", got, want)
	}
}

func TestSyncPoolPreloadBuildsRootWithoutAddMetadata(t *testing.T) {
	t.Parallel()

	preload := make(chan BlobsTreeInitRecord, 3)
	idA := mustSyncBlobIDFromHex(t, strings.Repeat("01", proto.SyncBlobIDSize))
	idB := mustSyncBlobIDFromHex(t, strings.Repeat("02", proto.SyncBlobIDSize))
	ttl := uint32(time.Now().Unix()) + 3600
	preload <- BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl}
	preload <- BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl}
	preload <- BlobsTreeInitRecord{SyncBlobID: idB, ExpiresAt: ttl}
	close(preload)

	expectedRoot := mustBuildMessageIndexRoot(t,
		BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idB, ExpiresAt: ttl},
	)

	pool := NewBlobsTree(nil, preload)
	t.Cleanup(pool.Close)

	roots := pool.copyRoots()
	if len(roots) != 2 {
		t.Fatalf("roots len = %d, want 2", len(roots))
	}
	if got, want := roots[len(roots)-1].ID, expectedRoot.Hash(); got != want {
		t.Fatalf("preloaded root id = %x, want %x", got, want)
	}

	rootEntries := liveSyncPoolRootEntriesForTest(pool)
	if rootEntries[0].createdByAddingNode != nil {
		t.Fatal("expected empty root without add metadata")
	}
	if rootEntries[1].createdByAddingNode != nil {
		t.Fatal("expected preload root without add metadata")
	}
	if _, ok := pool.Node(expectedRoot.Hash()); !ok {
		t.Fatal("expected final root to be indexed")
	}
}

func TestSyncPoolIndexesSharedSubtreeOnce(t *testing.T) {
	t.Parallel()

	ttl := uint32(time.Now().Unix()) + 3600
	idA := mustSyncBlobIDFromHex(t, strings.Repeat("01", proto.SyncBlobIDSize))
	idB := mustSyncBlobIDFromHex(t, strings.Repeat("02", proto.SyncBlobIDSize))
	idC := mustSyncBlobIDFromHex(t, strings.Repeat("11", proto.SyncBlobIDSize))

	baseRoot := mustBuildMessageIndexRoot(t,
		BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idB, ExpiresAt: ttl},
	)

	reusedChild, ok := baseRoot.Child(0)
	if !ok {
		t.Fatal("expected reused child in slot 0")
	}
	reusedLeaf, ok := reusedChild.Child(1)
	if !ok {
		t.Fatal("expected reused leaf in slot 1")
	}

	extendedRoot, err := addMessageIndexNode(baseRoot, idC.Hex(), ttl)
	if err != nil {
		t.Fatalf("extend root with sibling branch: %v", err)
	}

	pool := NewBlobsTree(nil, nil)
	t.Cleanup(pool.Close)
	resetPoolRootsForTest(pool)

	pool.mu.Lock()
	pool.appendRootLocked(baseRoot, time.Now().Unix(), nil)
	baseHashesLen := len(pool.hashes)
	pool.appendRootLocked(extendedRoot, time.Now().Unix(), nil)
	extendedHashesLen := len(pool.hashes)
	pool.mu.Unlock()

	if got, want := baseHashesLen, 4; got != want {
		t.Fatalf("base hash count = %d, want %d", got, want)
	}
	if got, want := extendedHashesLen, 6; got != want {
		t.Fatalf("extended hash count = %d, want %d", got, want)
	}

	storedLeaf, ok := pool.Node(reusedLeaf.Hash())
	if !ok {
		t.Fatal("expected reused leaf lookup by hash")
	}
	if got, want := storedLeaf.Hash(), reusedLeaf.Hash(); got != want {
		t.Fatalf("reused leaf id = %x, want %x", got, want)
	}
}

func TestSyncPoolObsoleteRootGCCompactsRoots(t *testing.T) {
	t.Parallel()

	ttl := uint32(time.Now().Unix()) + 3600
	idA := mustSyncBlobIDFromHex(t, strings.Repeat("01", proto.SyncBlobIDSize))
	idB := mustSyncBlobIDFromHex(t, strings.Repeat("02", proto.SyncBlobIDSize))
	idC := mustSyncBlobIDFromHex(t, strings.Repeat("03", proto.SyncBlobIDSize))
	idD := mustSyncBlobIDFromHex(t, strings.Repeat("04", proto.SyncBlobIDSize))

	rootA := mustBuildMessageIndexRoot(t, BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl})
	rootB := mustBuildMessageIndexRoot(t,
		BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idB, ExpiresAt: ttl},
	)
	rootC := mustBuildMessageIndexRoot(t,
		BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idB, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idC, ExpiresAt: ttl},
	)
	rootD := mustBuildMessageIndexRoot(t,
		BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idB, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idC, ExpiresAt: ttl},
		BlobsTreeInitRecord{SyncBlobID: idD, ExpiresAt: ttl},
	)

	pool := NewBlobsTree(nil, nil)
	t.Cleanup(pool.Close)
	resetPoolRootsForTest(pool)

	baseTime := time.Now().Unix() - int64(testSyncPoolRootRetention/time.Second) - 1

	pool.mu.Lock()
	pool.appendRootLocked(rootA, baseTime, &blobsAddedNodeRecord{Prefix: strings.ToLower(idA.Hex()), ExpiresAt: ttl})
	pool.appendRootLocked(rootB, baseTime+1, &blobsAddedNodeRecord{Prefix: strings.ToLower(idB.Hex()), ExpiresAt: ttl})
	pool.appendRootLocked(rootC, baseTime+2, &blobsAddedNodeRecord{Prefix: strings.ToLower(idC.Hex()), ExpiresAt: ttl})
	pool.appendRootLocked(rootD, baseTime+3, &blobsAddedNodeRecord{Prefix: strings.ToLower(idD.Hex()), ExpiresAt: ttl})
	deletedBlobIDs := pool.collectObsoleteRootsLocked(baseTime + 3 + int64(testSyncPoolRootRetention/time.Second))
	rootsHead := pool.rootsHead
	rootsLen := len(pool.roots)
	pool.mu.Unlock()

	liveRoots := liveSyncPoolRootEntriesForTest(pool)

	if got, want := len(deletedBlobIDs), 0; got != want {
		t.Fatalf("deleted blob ids len = %d, want %d", got, want)
	}
	if got, want := rootsHead, 0; got != want {
		t.Fatalf("roots head = %d, want %d", got, want)
	}
	if got, want := rootsLen, 1; got != want {
		t.Fatalf("roots len = %d, want %d", got, want)
	}
	if got, want := len(liveRoots), 1; got != want {
		t.Fatalf("live roots len = %d, want %d", got, want)
	}
	if liveRoots[0].createdByAddingNode != nil {
		t.Fatal("expected surviving root to clear add metadata after obsolete-root GC")
	}
	if got, want := liveRoots[0].node.node.Hash(), rootD.Hash(); got != want {
		t.Fatalf("surviving root id = %x, want %x", got, want)
	}
}

func TestSyncPoolObsoleteRootGCDeletesUnsharedLeaf(t *testing.T) {
	t.Parallel()

	storage := &syncPoolStorageStub{}
	pool := NewBlobsTree(storage, nil)
	t.Cleanup(pool.Close)
	resetPoolRootsForTest(pool)

	ttl := uint32(time.Now().Unix()) + 3600
	idA := mustSyncBlobIDFromHex(t, strings.Repeat("0a", proto.SyncBlobIDSize))
	idB := mustSyncBlobIDFromHex(t, strings.Repeat("0b", proto.SyncBlobIDSize))

	rootA := mustBuildMessageIndexRoot(t, BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl})
	rootB := mustBuildMessageIndexRoot(t, BlobsTreeInitRecord{SyncBlobID: idB, ExpiresAt: ttl})

	baseTime := time.Now().Unix() - int64(testSyncPoolRootRetention/time.Second) - 1

	pool.mu.Lock()
	pool.appendRootLocked(rootA, baseTime, nil)
	pool.appendRootLocked(rootB, baseTime+1, nil)
	pool.mu.Unlock()

	pool.runGarbageCollection(baseTime + 1 + int64(testSyncPoolRootRetention/time.Second))

	roots := pool.copyRoots()
	if got, want := len(roots), 1; got != want {
		t.Fatalf("roots len = %d, want %d", got, want)
	}
	if _, ok := pool.Node(rootA.Hash()); ok {
		t.Fatal("expected obsolete root id to be removed from index")
	}
	if _, ok := pool.Node(rootB.Hash()); !ok {
		t.Fatal("expected surviving root id to remain indexed")
	}

	deleted := storage.Deleted()
	if got, want := len(deleted), 1; got != want {
		t.Fatalf("deleted blob count = %d, want %d", got, want)
	}
	if got, want := deleted[0], idA; got != want {
		t.Fatalf("deleted blob id = %s, want %s", got.Hex(), want.Hex())
	}
}

func TestSyncPoolObsoleteRootGCKeepsSharedSubtree(t *testing.T) {
	t.Parallel()

	storage := &syncPoolStorageStub{}
	pool := NewBlobsTree(storage, nil)
	t.Cleanup(pool.Close)
	resetPoolRootsForTest(pool)

	ttl := uint32(time.Now().Unix()) + 3600
	idA := mustSyncBlobIDFromHex(t, strings.Repeat("0c", proto.SyncBlobIDSize))
	idB := mustSyncBlobIDFromHex(t, strings.Repeat("0d", proto.SyncBlobIDSize))

	rootA := mustBuildMessageIndexRoot(t, BlobsTreeInitRecord{SyncBlobID: idA, ExpiresAt: ttl})
	sharedChild, ok := rootA.Child(0)
	if !ok {
		t.Fatal("expected shared child in root A")
	}
	rootB, err := addMessageIndexNode(rootA, idB.Hex(), ttl)
	if err != nil {
		t.Fatalf("build root B: %v", err)
	}

	baseTime := time.Now().Unix() - int64(testSyncPoolRootRetention/time.Second) - 1

	pool.mu.Lock()
	pool.appendRootLocked(rootA, baseTime, nil)
	pool.appendRootLocked(rootB, baseTime+1, nil)
	sharedEntry, ok := pool.hashes[sharedChild.Hash()]
	if !ok {
		pool.mu.Unlock()
		t.Fatal("expected shared child to be indexed")
	}
	beforeRefs := sharedEntry.refs
	pool.mu.Unlock()

	pool.runGarbageCollection(baseTime + 1 + int64(testSyncPoolRootRetention/time.Second))

	roots := pool.copyRoots()
	if got, want := len(roots), 1; got != want {
		t.Fatalf("roots len = %d, want %d", got, want)
	}
	if beforeRefs < 2 {
		t.Fatalf("shared child refs before gc = %d, want at least 2", beforeRefs)
	}
	if _, ok := pool.Node(sharedChild.Hash()); !ok {
		t.Fatal("expected shared descendant id to remain indexed")
	}

	deleted := storage.Deleted()
	if len(deleted) != 0 {
		t.Fatalf("deleted blob count = %d, want 0", len(deleted))
	}
}

func liveSyncPoolRootEntriesForTest(pool *BlobsTree) []blobsTreeRootEntry {
	pool.mu.RLock()
	defer pool.mu.RUnlock()

	out := make([]blobsTreeRootEntry, 0, pool.liveRootsLenLocked())
	for _, root := range pool.roots[pool.rootsHead:] {
		out = append(out, blobsTreeRootEntry{
			createdAt:           root.createdAt,
			node:                root.node,
			createdByAddingNode: cloneBlobsAddedNodeRecord(root.createdByAddingNode),
		})
	}
	return out
}

func resetPoolRootsForTest(pool *BlobsTree) {
	pool.mu.Lock()
	defer pool.mu.Unlock()

	if pool.liveRootsLenLocked() != 1 {
		panic("resetPoolRootsForTest expects a single initial root")
	}
	initialRoot := pool.roots[pool.rootsHead].node
	pool.roots = nil
	pool.rootsHead = 0
	pool.releaseIndexedNodeLocked(initialRoot, nil)
}

func mustChildNode(t *testing.T, pool *BlobsTree, node proto.MessageIndexNode, slot int) (proto.MessageIndexNodeID, proto.MessageIndexNode) {
	t.Helper()

	if node.Branch == nil {
		t.Fatal("expected branch node")
	}
	childID := node.Branch.ChildrenIDs[slot]
	if childID == nil {
		t.Fatalf("expected child in slot %d", slot)
	}
	child, ok := pool.Node(*childID)
	if !ok {
		t.Fatalf("expected child node %s", childID.Hex())
	}
	return *childID, child
}

func mustBuildMessageIndexRoot(t *testing.T, records ...BlobsTreeInitRecord) *messageIndexNode {
	t.Helper()

	var root *messageIndexNode
	for _, record := range records {
		nextRoot, err := addMessageIndexNode(root, record.SyncBlobID.Hex(), record.ExpiresAt)
		if err != nil {
			t.Fatalf("build message index root: %v", err)
		}
		root = nextRoot
	}
	if root == nil {
		return newEmptyMessageIndexNode()
	}
	return root
}
