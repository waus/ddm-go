package model

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

type storage interface {
	DeleteSyncBlobByID(ctx context.Context, blobID proto.SyncBlobID) error
}

type BlobsTreeInitRecord struct {
	SyncBlobID proto.SyncBlobID
	ExpiresAt  uint32
}

type blobsRootRecord struct {
	CreatedAt int64
	ID        proto.MessageIndexNodeID
	Node      proto.MessageIndexNode
}

type blobsAddedNodeRecord struct {
	Prefix    string
	ExpiresAt uint32
}

type indexedMessageIndexNode struct {
	node *messageIndexNode
	refs uint32
}

type blobsTreeRootEntry struct {
	createdAt           int64
	node                *indexedMessageIndexNode
	createdByAddingNode *blobsAddedNodeRecord
}

type BlobsTree struct {
	storage   storage
	mu        sync.RWMutex
	hashes    map[proto.MessageIndexNodeID]*indexedMessageIndexNode
	roots     []blobsTreeRootEntry
	rootsHead int
	Close     func()
}

func NewBlobsTree(storage storage, preload <-chan BlobsTreeInitRecord) *BlobsTree {
	stop := make(chan struct{})
	pool := &BlobsTree{
		storage: storage,
		hashes:  make(map[proto.MessageIndexNodeID]*indexedMessageIndexNode),
		Close: sync.OnceFunc(func() {
			stop <- struct{}{}
		}),
	}
	pool.appendRootLocked(newEmptyMessageIndexNode(), time.Now().Unix(), nil)

	pool.preload(preload)
	go pool.worker(stop)
	return pool
}

func (p *BlobsTree) Add(id proto.SyncBlobID, ttl uint32) (proto.MessageIndexNodeID, bool, error) {
	now := time.Now().Unix()
	addedNode := &blobsAddedNodeRecord{
		Prefix:    id.Hex(),
		ExpiresAt: ttl,
	}

	p.mu.Lock()
	previousRoot := p.latestRootLocked()
	previousNode := previousRoot.node.node

	nextRoot, err := addMessageIndexNode(previousNode, addedNode.Prefix, ttl)
	if err != nil {
		p.mu.Unlock()
		return proto.MessageIndexNodeID{}, false, err
	}

	rootChanged := nextRoot.Hash() != previousRoot.node.node.Hash()
	if rootChanged {
		p.appendRootLocked(nextRoot, now, addedNode)
	}
	p.mu.Unlock()
	return nextRoot.Hash(), rootChanged, nil
}

func (p *BlobsTree) LatestRoot() blobsRootRecord {
	p.mu.RLock()
	defer p.mu.RUnlock()

	root := p.latestRootLocked()
	return snapshotBlobsRootRecord(root)
}

func (p *BlobsTree) Node(id proto.MessageIndexNodeID) (proto.MessageIndexNode, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	node, ok := p.hashes[id]
	if !ok {
		return proto.MessageIndexNode{}, false
	}
	return mustProtoMessageIndexNode(node.node), true
}

func (p *BlobsTree) worker(stop chan struct{}) {
	t := time.NewTicker(blobStorageGcInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			p.runGarbageCollection(time.Now().Unix())
		}
	}
}

func (p *BlobsTree) preload(preload <-chan BlobsTreeInitRecord) {
	if preload == nil {
		return
	}

	var root *messageIndexNode
	hasRoot := false
	for record := range preload {
		nextRoot, err := addMessageIndexNode(root, record.SyncBlobID.Hex(), record.ExpiresAt)
		if err != nil {
			panic(fmt.Sprintf("preload sync pool: %v", err))
		}
		root = nextRoot
		hasRoot = true
	}
	if !hasRoot {
		return
	}

	p.appendRootLocked(root, time.Now().Unix(), nil)
}

func (p *BlobsTree) runGarbageCollection(now int64) {
	threshold := uint32(now)
	var deletedBlobIDs []proto.SyncBlobID

	p.mu.Lock()
	p.collectExpiredMessagesLocked(threshold, now)
	deletedBlobIDs = p.collectObsoleteRootsLocked(now)
	p.mu.Unlock()

	failedDeletes := p.deleteBlobIDs(deletedBlobIDs)
	if len(failedDeletes) > 0 {
		for _, blobID := range failedDeletes {
			slog.Warn("failed to delete obsolete", "blobID", blobID.String())
		}
	}
}

func (p *BlobsTree) latestRootLocked() blobsTreeRootEntry {
	if p.liveRootsLenLocked() == 0 {
		panic("blobs tree must always have a root")
	}
	return p.roots[len(p.roots)-1]
}

func (p *BlobsTree) appendRootLocked(root *messageIndexNode, createdAt int64, createdByAddingNode *blobsAddedNodeRecord) {
	entry := p.retainIndexedNodeLocked(root)
	p.roots = append(p.roots, blobsTreeRootEntry{
		createdAt:           createdAt,
		node:                entry,
		createdByAddingNode: cloneBlobsAddedNodeRecord(createdByAddingNode),
	})
}

func (p *BlobsTree) retainIndexedNodeLocked(node *messageIndexNode) *indexedMessageIndexNode {
	entry := p.indexNodeLocked(node)
	entry.refs++
	return entry
}

func (p *BlobsTree) liveRootsLenLocked() int {
	return len(p.roots) - p.rootsHead
}

func (p *BlobsTree) collectExpiredMessagesLocked(threshold uint32, now int64) bool {
	previousRoot := p.latestRootLocked()
	if previousRoot.node.node.ChildrenCount() == 0 {
		return false
	}
	minChildTTL := previousRoot.node.node.MinChildTTL()
	if minChildTTL == 0 || minChildTTL > threshold {
		return false
	}

	nextRoot, err := collectExpiredMessageIndexGarbage(previousRoot.node.node, threshold)
	if err != nil {
		return false
	}

	rootChanged := nextRoot.Hash() != previousRoot.node.node.Hash()
	if rootChanged {
		p.appendRootLocked(nextRoot, now, nil)
	}
	return rootChanged
}

func (p *BlobsTree) collectObsoleteRootsLocked(now int64) []proto.SyncBlobID {
	if p.liveRootsLenLocked() <= 1 {
		return nil
	}

	expiredBefore := now - int64(blobStorageRootRetention/time.Second)
	deletedBlobIDs := make([]proto.SyncBlobID, 0)
	for p.liveRootsLenLocked() > 1 {
		root := p.roots[p.rootsHead]
		if root.createdAt > expiredBefore {
			break
		}
		p.releaseIndexedNodeLocked(root.node, &deletedBlobIDs)
		p.roots[p.rootsHead] = blobsTreeRootEntry{}
		p.rootsHead++
	}
	if len(deletedBlobIDs) == 0 && p.rootsHead == 0 {
		return nil
	}

	if p.liveRootsLenLocked() > 0 {
		p.roots[p.rootsHead].createdByAddingNode = nil
	}
	p.compactRootsLocked()
	return deletedBlobIDs
}

func (p *BlobsTree) compactRootsLocked() {
	if p.rootsHead == 0 || p.rootsHead <= len(p.roots)/2 {
		return
	}

	compactedRoots := make([]blobsTreeRootEntry, p.liveRootsLenLocked())
	copy(compactedRoots, p.roots[p.rootsHead:])
	p.roots = compactedRoots
	p.rootsHead = 0
}

func (p *BlobsTree) indexNodeLocked(node *messageIndexNode) *indexedMessageIndexNode {
	if node == nil {
		return nil
	}
	if existing, exists := p.hashes[node.Hash()]; exists {
		return existing
	}

	entry := &indexedMessageIndexNode{node: node}
	p.hashes[node.Hash()] = entry
	for i, child := range node.children {
		if child == nil {
			continue
		}
		indexedChild := p.indexNodeLocked(child)
		node.children[i] = indexedChild.node
		indexedChild.refs++
	}
	return entry
}

func (p *BlobsTree) releaseIndexedNodeLocked(entry *indexedMessageIndexNode, deletedBlobIDs *[]proto.SyncBlobID) {
	if entry == nil {
		return
	}
	if entry.refs == 0 {
		panic(fmt.Sprintf("message index node %s refcount underflow", entry.node.Hash().Hex()))
	}

	entry.refs--
	if entry.refs > 0 {
		return
	}
	p.deleteIndexedNodeLocked(entry, deletedBlobIDs)
}

func (p *BlobsTree) deleteIndexedNodeLocked(entry *indexedMessageIndexNode, deletedBlobIDs *[]proto.SyncBlobID) {
	if entry == nil || entry.node == nil {
		return
	}

	nodeHash := entry.node.Hash()
	storedEntry, ok := p.hashes[nodeHash]
	if !ok {
		return
	}
	if storedEntry != entry {
		panic(fmt.Sprintf("message index node %s entry mismatch", nodeHash.Hex()))
	}
	delete(p.hashes, nodeHash)

	for _, child := range entry.node.children {
		if child == nil {
			continue
		}
		childEntry, ok := p.hashes[child.Hash()]
		if !ok {
			panic(fmt.Sprintf("message index child %s missing during delete", child.Hash().Hex()))
		}
		p.releaseIndexedNodeLocked(childEntry, deletedBlobIDs)
	}

	blobID, isLeaf, err := entry.node.SyncBlobID()
	if err != nil || !isLeaf {
		return
	}
	*deletedBlobIDs = append(*deletedBlobIDs, blobID)
}

func (p *BlobsTree) deleteBlobIDs(blobIDs []proto.SyncBlobID) []proto.SyncBlobID {
	if len(blobIDs) == 0 {
		return nil
	}

	failedDeletes := make([]proto.SyncBlobID, 0)
	for _, blobID := range blobIDs {
		if err := p.storage.DeleteSyncBlobByID(context.Background(), blobID); err != nil {
			failedDeletes = append(failedDeletes, blobID)
		}
	}
	return failedDeletes
}

func cloneBlobsAddedNodeRecord(record *blobsAddedNodeRecord) *blobsAddedNodeRecord {
	if record == nil {
		return nil
	}
	recordCopy := *record
	return &recordCopy
}

func snapshotBlobsRootRecord(root blobsTreeRootEntry) blobsRootRecord {
	return blobsRootRecord{
		CreatedAt: root.createdAt,
		ID:        root.node.node.Hash(),
		Node:      mustProtoMessageIndexNode(root.node.node),
	}
}

func mustProtoMessageIndexNode(node *messageIndexNode) proto.MessageIndexNode {
	protoNode, err := node.Proto()
	if err != nil {
		panic(fmt.Sprintf("convert message index node: %v", err))
	}
	return protoNode
}
