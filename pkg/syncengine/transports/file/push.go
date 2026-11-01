package file

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func (c *SyncSourceClient) Push(ctx context.Context, blob proto.SyncBlob) error {
	if ctx == nil {
		ctx = context.Background()
	}

	expiresAt := proto.MustParseBlob(blob.Payload).ExpiresTime
	now := time.Now().UTC().Unix()

	c.mu.Lock()
	defer c.mu.Unlock()

	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin push transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	leaf := newMessageIndexLeaf(blob.ID.Hex(), expiresAt)
	if err := insertSyncBlob(ctx, tx, blob, expiresAt, leaf.Hash()); err != nil {
		return err
	}

	nextRootID, err := c.insertBlobIntoMessageIndex(ctx, tx, blob.ID, expiresAt, now)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit push transaction: %w", err)
	}
	c.rootID = &nextRootID
	return nil
}

func insertSyncBlob(ctx context.Context, tx *sql.Tx, blob proto.SyncBlob, expiresAt uint32, leafID proto.MessageIndexNodeID) error {
	if _, err := tx.ExecContext(ctx, queryInsertBlob, blob.ID[:], int64(expiresAt), leafID[:], blob.Payload); err != nil {
		return fmt.Errorf("insert blob %s: %w", blob.ID.Hex(), err)
	}
	return nil
}

func (c *SyncSourceClient) insertBlobIntoMessageIndex(
	ctx context.Context,
	tx *sql.Tx,
	blobID proto.SyncBlobID,
	expiresAt uint32,
	now int64,
) (proto.MessageIndexNodeID, error) {
	root, err := c.loadRootForInsert(ctx, tx, now)
	if err != nil {
		return proto.MessageIndexNodeID{}, err
	}

	result, err := insertMessageIndexNode(ctx, tx, root, blobID.Hex(), expiresAt, now)
	if err != nil {
		return proto.MessageIndexNodeID{}, err
	}
	if !result.changed {
		return root.Hash(), nil
	}
	if err := insertMessageIndexBranches(ctx, tx, result.insertBranches); err != nil {
		return proto.MessageIndexNodeID{}, err
	}
	if err := deleteObsoleteBranches(ctx, tx, result.obsoleteBranchIDs, branchIDs(result.insertBranches)); err != nil {
		return proto.MessageIndexNodeID{}, err
	}
	return result.node.Hash(), nil
}

func (c *SyncSourceClient) loadRootForInsert(ctx context.Context, tx *sql.Tx, now int64) (proto.MessageIndexNode, error) {
	if c.rootID == nil {
		return newMessageIndexBranch("", [messageIndexChildSlotCount]*proto.MessageIndexNodeID{}), nil
	}

	root, err := loadMessageIndexNodeAtTx(ctx, tx, *c.rootID, now)
	if err != nil {
		return proto.MessageIndexNode{}, fmt.Errorf("load root %s: %w", c.rootID.Hex(), err)
	}
	if root == nil {
		return proto.MessageIndexNode{}, fmt.Errorf("root node %s is missing", c.rootID.Hex())
	}
	return *root, nil
}

type messageIndexInsertResult struct {
	node              proto.MessageIndexNode
	changed           bool
	insertBranches    []proto.MessageIndexNode
	obsoleteBranchIDs []proto.MessageIndexNodeID
}

func insertMessageIndexNode(
	ctx context.Context,
	tx *sql.Tx,
	node proto.MessageIndexNode,
	prefix string,
	expiresAt uint32,
	now int64,
) (messageIndexInsertResult, error) {
	if err := node.Validate(); err != nil {
		return messageIndexInsertResult{}, fmt.Errorf("validate message index node: %w", err)
	}

	nodePrefix := messageIndexNodePrefix(node)
	sharedLen := sharedPrefixLen(nodePrefix, prefix)
	if sharedLen < len(nodePrefix) {
		return splitForInsertedLeaf(node, prefix, expiresAt, sharedLen)
	}
	if node.Leaf != nil {
		return messageIndexInsertResult{node: node}, nil
	}
	return insertIntoBranch(ctx, tx, node, prefix, expiresAt, now, sharedLen)
}

func insertIntoBranch(
	ctx context.Context,
	tx *sql.Tx,
	branch proto.MessageIndexNode,
	prefix string,
	expiresAt uint32,
	now int64,
	branchPrefixLen int,
) (messageIndexInsertResult, error) {
	slot := hexNibbleIndex(prefix[branchPrefixLen])
	childrenIDs := branch.Branch.ChildrenIDs
	childID := childrenIDs[slot]
	if childID == nil {
		return insertIntoEmptyBranchSlot(ctx, tx, branch, childrenIDs, slot, prefix, expiresAt, now)
	}

	child, err := loadMessageIndexNodeAtTx(ctx, tx, *childID, now)
	if err != nil {
		return messageIndexInsertResult{}, fmt.Errorf("load child %s: %w", childID.Hex(), err)
	}
	if child == nil {
		return messageIndexInsertResult{}, fmt.Errorf("message index child %s is missing", childID.Hex())
	}

	childResult, err := insertMessageIndexNode(ctx, tx, *child, prefix, expiresAt, now)
	if err != nil {
		return messageIndexInsertResult{}, err
	}
	if !childResult.changed {
		return messageIndexInsertResult{node: branch}, nil
	}

	nextChildID := childResult.node.Hash()
	childrenIDs[slot] = &nextChildID
	nextBranch, err := rebuildMessageIndexBranch(ctx, tx, branch.Branch.Prefix, childrenIDs, map[proto.MessageIndexNodeID]proto.MessageIndexNode{
		nextChildID: childResult.node,
	}, now)
	if err != nil {
		return messageIndexInsertResult{}, err
	}
	return changedBranchInsertResult(branch, nextBranch, &childResult), nil
}

func insertIntoEmptyBranchSlot(
	ctx context.Context,
	tx *sql.Tx,
	branch proto.MessageIndexNode,
	childrenIDs [messageIndexChildSlotCount]*proto.MessageIndexNodeID,
	slot int,
	prefix string,
	expiresAt uint32,
	now int64,
) (messageIndexInsertResult, error) {
	leaf := newMessageIndexLeaf(prefix, expiresAt)
	leafID := leaf.Hash()
	childrenIDs[slot] = &leafID

	nextBranch, err := rebuildMessageIndexBranch(ctx, tx, branch.Branch.Prefix, childrenIDs, map[proto.MessageIndexNodeID]proto.MessageIndexNode{
		leafID: leaf,
	}, now)
	if err != nil {
		return messageIndexInsertResult{}, err
	}
	return changedBranchInsertResult(branch, nextBranch, nil), nil
}

func splitForInsertedLeaf(node proto.MessageIndexNode, prefix string, expiresAt uint32, sharedLen int) (messageIndexInsertResult, error) {
	leaf := newMessageIndexLeaf(prefix, expiresAt)
	nextBranch, err := splitMessageIndexNode(node, leaf, prefix[:sharedLen])
	if err != nil {
		return messageIndexInsertResult{}, err
	}
	return messageIndexInsertResult{
		node:           nextBranch,
		changed:        true,
		insertBranches: []proto.MessageIndexNode{nextBranch},
	}, nil
}

func changedBranchInsertResult(
	previousBranch proto.MessageIndexNode,
	nextBranch proto.MessageIndexNode,
	childResult *messageIndexInsertResult,
) messageIndexInsertResult {
	result := messageIndexInsertResult{
		node:    nextBranch,
		changed: nextBranch.Hash() != previousBranch.Hash(),
	}
	if childResult != nil {
		result.insertBranches = append(result.insertBranches, childResult.insertBranches...)
		result.obsoleteBranchIDs = append(result.obsoleteBranchIDs, childResult.obsoleteBranchIDs...)
	}
	if !result.changed {
		return result
	}
	result.insertBranches = append(result.insertBranches, nextBranch)
	if previousBranch.Branch != nil {
		result.obsoleteBranchIDs = append(result.obsoleteBranchIDs, previousBranch.Hash())
	}
	return result
}

func splitMessageIndexNode(left proto.MessageIndexNode, right proto.MessageIndexNode, prefix string) (proto.MessageIndexNode, error) {
	leftPrefix := messageIndexNodePrefix(left)
	rightPrefix := messageIndexNodePrefix(right)
	if len(leftPrefix) <= len(prefix) || len(rightPrefix) <= len(prefix) {
		return proto.MessageIndexNode{}, fmt.Errorf("split prefix %q does not separate %q and %q", prefix, leftPrefix, rightPrefix)
	}

	leftSlot := hexNibbleIndex(leftPrefix[len(prefix)])
	rightSlot := hexNibbleIndex(rightPrefix[len(prefix)])
	if leftSlot == rightSlot {
		return proto.MessageIndexNode{}, fmt.Errorf("split children share slot %d", leftSlot)
	}

	children := [messageIndexChildSlotCount]proto.MessageIndexNode{}
	children[leftSlot] = left
	children[rightSlot] = right
	return buildMessageIndexBranchFromChildren(prefix, children), nil
}

func rebuildMessageIndexBranch(
	ctx context.Context,
	tx *sql.Tx,
	prefix string,
	childrenIDs [messageIndexChildSlotCount]*proto.MessageIndexNodeID,
	overrides map[proto.MessageIndexNodeID]proto.MessageIndexNode,
	now int64,
) (proto.MessageIndexNode, error) {
	children := [messageIndexChildSlotCount]proto.MessageIndexNode{}
	for slot, childID := range childrenIDs {
		if childID == nil {
			continue
		}
		if child, ok := overrides[*childID]; ok {
			children[slot] = child
			continue
		}
		child, err := loadMessageIndexNodeAtTx(ctx, tx, *childID, now)
		if err != nil {
			return proto.MessageIndexNode{}, fmt.Errorf("load branch child %s: %w", childID.Hex(), err)
		}
		if child == nil {
			return proto.MessageIndexNode{}, fmt.Errorf("message index child %s is missing", childID.Hex())
		}
		children[slot] = *child
	}
	return buildMessageIndexBranchFromChildren(prefix, children), nil
}

func buildMessageIndexBranchFromChildren(prefix string, children [messageIndexChildSlotCount]proto.MessageIndexNode) proto.MessageIndexNode {
	childrenIDs := [messageIndexChildSlotCount]*proto.MessageIndexNodeID{}
	var childrenCount uint32
	var minTTL uint32
	var maxTTL uint32
	for slot, child := range children {
		if child.Leaf == nil && child.Branch == nil {
			continue
		}
		childID := child.Hash()
		childrenIDs[slot] = &childID
		metrics := collectMessageIndexNodeMetrics(child)
		childrenCount += metrics.childrenCount
		minTTL = minUint32NonZero(minTTL, metrics.minTTL)
		maxTTL = max(maxTTL, metrics.maxTTL)
	}
	return newMessageIndexBranch(prefix, childrenIDs, childrenCount, minTTL, maxTTL)
}

func newMessageIndexBranch(prefix string, childrenIDs [messageIndexChildSlotCount]*proto.MessageIndexNodeID, metrics ...uint32) proto.MessageIndexNode {
	var childrenCount uint32
	var minTTL uint32
	var maxTTL uint32
	if len(metrics) >= 3 {
		childrenCount = metrics[0]
		minTTL = metrics[1]
		maxTTL = metrics[2]
	}
	return proto.MessageIndexNode{
		Branch: &proto.MessageIndexBranch{
			Prefix:        prefix,
			ChildrenCount: childrenCount,
			MinTTL:        minTTL,
			MaxTTL:        maxTTL,
			ChildrenIDs:   childrenIDs,
		},
	}
}

func newMessageIndexLeaf(prefix string, expiresAt uint32) proto.MessageIndexNode {
	blobID, err := syncBlobIDFromHex(prefix)
	if err != nil {
		panic(err)
	}
	return proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{
			SyncBlobID: blobID,
			TTL:        expiresAt,
		},
	}
}

type messageIndexNodeMetrics struct {
	childrenCount uint32
	minTTL        uint32
	maxTTL        uint32
}

func collectMessageIndexNodeMetrics(node proto.MessageIndexNode) messageIndexNodeMetrics {
	if node.Leaf != nil {
		return messageIndexNodeMetrics{
			childrenCount: 1,
			minTTL:        node.Leaf.TTL,
			maxTTL:        node.Leaf.TTL,
		}
	}
	return messageIndexNodeMetrics{
		childrenCount: node.Branch.ChildrenCount,
		minTTL:        node.Branch.MinTTL,
		maxTTL:        node.Branch.MaxTTL,
	}
}

func insertMessageIndexBranches(ctx context.Context, tx *sql.Tx, branches []proto.MessageIndexNode) error {
	for _, branch := range branches {
		if branch.Branch == nil {
			continue
		}
		branchID := branch.Hash()
		if err := branch.Validate(); err != nil {
			return fmt.Errorf("validate branch %s: %w", branchID.Hex(), err)
		}
		if _, err := tx.ExecContext(
			ctx,
			queryInsertBranch,
			branchID[:],
			branch.Branch.Prefix,
			int64(branch.Branch.ChildrenCount),
			int64(branch.Branch.MinTTL),
			int64(branch.Branch.MaxTTL),
			encodeChildrenHashes(branch.Branch.ChildrenIDs),
		); err != nil {
			return fmt.Errorf("insert branch %s: %w", branchID.Hex(), err)
		}
	}
	return nil
}

func deleteObsoleteBranches(
	ctx context.Context,
	tx *sql.Tx,
	obsoleteBranchIDs []proto.MessageIndexNodeID,
	keepBranchIDs map[proto.MessageIndexNodeID]struct{},
) error {
	args := make([]any, 0)
	seen := make(map[proto.MessageIndexNodeID]struct{})
	for _, branchID := range obsoleteBranchIDs {
		if _, keep := keepBranchIDs[branchID]; keep {
			continue
		}
		if _, exists := seen[branchID]; exists {
			continue
		}
		seen[branchID] = struct{}{}
		args = append(args, append([]byte(nil), branchID[:]...))
	}
	if len(args) == 0 {
		return nil
	}

	placeholders := strings.TrimRight(strings.Repeat("?,", len(args)), ",")
	query := queryDeleteBranchesByIDsPrefix + placeholders + queryDeleteBranchesByIDsSuffix
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("delete obsolete branches: %w", err)
	}
	return nil
}

func branchIDs(branches []proto.MessageIndexNode) map[proto.MessageIndexNodeID]struct{} {
	out := make(map[proto.MessageIndexNodeID]struct{}, len(branches))
	for _, branch := range branches {
		if branch.Branch == nil {
			continue
		}
		out[branch.Hash()] = struct{}{}
	}
	return out
}

func loadMessageIndexNodeAtTx(ctx context.Context, tx *sql.Tx, id proto.MessageIndexNodeID, now int64) (*proto.MessageIndexNode, error) {
	branchNode, branchErr := loadBranchNodeFromRow(id, tx.QueryRowContext(ctx, queryBranchByNodeID, id[:], now))
	if branchErr == nil {
		return branchNode, nil
	}
	if !errors.Is(branchErr, sql.ErrNoRows) {
		return nil, branchErr
	}

	leafNode, leafErr := loadLeafNodeFromRow(id, tx.QueryRowContext(ctx, queryLeafByNodeID, id[:], now))
	if leafErr == nil {
		return leafNode, nil
	}
	if errors.Is(leafErr, sql.ErrNoRows) {
		return nil, nil
	}
	return nil, leafErr
}

func messageIndexNodePrefix(node proto.MessageIndexNode) string {
	if node.Leaf != nil {
		return node.Leaf.SyncBlobID.Hex()
	}
	return node.Branch.Prefix
}

func sharedPrefixLen(a string, b string) int {
	limit := min(len(a), len(b))
	for i := 0; i < limit; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return limit
}

func hexNibbleIndex(value byte) int {
	switch {
	case value >= '0' && value <= '9':
		return int(value - '0')
	case value >= 'a' && value <= 'f':
		return int(value-'a') + 10
	default:
		panic(fmt.Sprintf("invalid hex nibble %q", value))
	}
}

func minUint32NonZero(a uint32, b uint32) uint32 {
	if a == 0 {
		return b
	}
	if b == 0 || a < b {
		return a
	}
	return b
}

func syncBlobIDFromHex(raw string) (proto.SyncBlobID, error) {
	if len(raw) != proto.SyncBlobIDSize*2 {
		return proto.SyncBlobID{}, fmt.Errorf("sync blob id hex must be %d characters, got %d", proto.SyncBlobIDSize*2, len(raw))
	}
	var out proto.SyncBlobID
	for i := 0; i < proto.SyncBlobIDSize; i++ {
		high := hexNibbleIndex(raw[i*2])
		low := hexNibbleIndex(raw[i*2+1])
		out[i] = byte(high<<4 | low)
	}
	return out, nil
}
