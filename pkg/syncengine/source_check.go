package syncengine

import (
	"context"
	"fmt"
	"math/rand"
	"strings"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func checkSource(ctx context.Context, configAtUnix func(int64) (proto.ConfigRuntime, error), s model.Source) error {
	root, err := s.GetMessageIndexRoot(ctx)
	if err != nil {
		return err
	}
	if root == nil {
		return nil
	}
	if err := root.Validate(); err != nil {
		return sourceCheckInvalid("validate root: %v", err)
	}
	if root.Branch != nil && root.Branch.ChildrenCount == 0 {
		return nil
	}

	for range sourceCheckSampleCount {
		if err := ctx.Err(); err != nil {
			return err
		}
		rank := sourceCheckRandomRank(root)
		if err := checkSourceSample(ctx, configAtUnix, s, root, rank); err != nil {
			return err
		}
	}
	return nil
}

func checkSourceSample(ctx context.Context, configAtUnix func(int64) (proto.ConfigRuntime, error), s model.Source, node *proto.MessageIndexNode, rank uint32) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if node.Leaf != nil {
			return checkSourceLeaf(ctx, configAtUnix, s, *node.Leaf)
		}

		branch := node.Branch
		if branch == nil {
			return sourceCheckInvalid("message index node must be leaf or branch")
		}
		if branch.ChildrenCount == 0 {
			return sourceCheckInvalid("sampled empty branch with prefix %q", branch.Prefix)
		}

		children, err := checkSourceLoadChildren(ctx, s, *branch)
		if err != nil {
			return err
		}

		var offset uint64
		var selected *proto.MessageIndexNode
		for _, child := range children {
			if child == nil {
				continue
			}
			childSize := uint64(sourceCheckSubtreeSize(child))
			if uint64(rank) < offset+childSize {
				selected = child
				rank = uint32(uint64(rank) - offset)
				break
			}
			offset += childSize
		}
		if selected == nil {
			return sourceCheckInvalid("rank %d is outside branch %q children count %d", rank, branch.Prefix, branch.ChildrenCount)
		}
		node = selected
	}
}

func checkSourceLoadChildren(ctx context.Context, s model.Source, branch proto.MessageIndexBranch) ([]*proto.MessageIndexNode, error) {
	out := make([]*proto.MessageIndexNode, len(branch.ChildrenIDs))
	var sum uint64
	var minTTL uint32
	var maxTTL uint32
	for slot, childID := range branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		child, err := s.GetMessageIndexNode(ctx, *childID)
		if err != nil {
			return out, err
		}
		if child == nil {
			return out, sourceCheckInvalid("sync source %s returned nil message index node %s", s.ID(), childID.Hex())
		}
		if err := child.Validate(); err != nil {
			return out, sourceCheckInvalid("validate child node %s: %v", childID.Hex(), err)
		}
		if got := child.Hash(); got != *childID {
			return out, sourceCheckInvalid("child node hash %s does not match referenced id %s", got.Hex(), childID.Hex())
		}
		if err := checkSourceChildSlot(branch.Prefix, slot, child); err != nil {
			return out, err
		}

		childSize := sourceCheckSubtreeSize(child)
		if childSize == 0 {
			return out, sourceCheckInvalid("child node %s has zero subtree size", childID.Hex())
		}
		sum += uint64(childSize)
		childMinTTL, childMaxTTL := sourceCheckTTLBounds(child)
		if minTTL == 0 || childMinTTL < minTTL {
			minTTL = childMinTTL
		}
		if childMaxTTL > maxTTL {
			maxTTL = childMaxTTL
		}
		out[slot] = child
	}
	if sum != uint64(branch.ChildrenCount) {
		return out, sourceCheckInvalid("branch %q children count %d does not match direct child sum %d", branch.Prefix, branch.ChildrenCount, sum)
	}
	if minTTL != branch.MinTTL || maxTTL != branch.MaxTTL {
		return out, sourceCheckInvalid(
			"branch %q ttl bounds min=%d max=%d do not match direct child bounds min=%d max=%d",
			branch.Prefix,
			branch.MinTTL,
			branch.MaxTTL,
			minTTL,
			maxTTL,
		)
	}
	return out, nil
}

func checkSourceLeaf(ctx context.Context, configAtUnix func(int64) (proto.ConfigRuntime, error), s model.Source, leaf proto.MessageIndexLeaf) error {
	results, err := s.GetSyncBlobs(ctx, []proto.SyncBlobID{leaf.SyncBlobID})
	if err != nil {
		return err
	}
	if len(results) != 1 {
		return sourceCheckInvalid("sync source %s returned %d sync blobs, want 1", s.ID(), len(results))
	}
	blob := results[0]
	if blob == nil {
		return sourceCheckInvalid("sync source %s returned nil sync blob %s", s.ID(), leaf.SyncBlobID.Hex())
	}
	if blob.ID != leaf.SyncBlobID {
		return sourceCheckInvalid("sync source %s returned sync blob %s, want %s", s.ID(), blob.ID.Hex(), leaf.SyncBlobID.Hex())
	}
	blobID, encrypted, err := validateSourceBlob(blob.Payload, configAtUnix)
	if err != nil {
		return sourceCheckInvalid("validate sampled sync blob %s: %v", leaf.SyncBlobID.Hex(), err)
	}
	if blobID != leaf.SyncBlobID {
		return sourceCheckInvalid("validated sync blob id %s does not match sampled leaf %s", blobID.Hex(), leaf.SyncBlobID.Hex())
	}
	if encrypted.ExpiresTime != leaf.TTL {
		return sourceCheckInvalid("sync blob %s ttl mismatch: tree=%d blob=%d", blobID.Hex(), leaf.TTL, encrypted.ExpiresTime)
	}
	return nil
}

func validateSourceBlob(blobPayload []byte, configAtUnix func(int64) (proto.ConfigRuntime, error)) (proto.SyncBlobID, proto.EncryptedMessage, error) {
	encrypted, err := proto.ParseBlob(blobPayload)
	if err != nil {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
	}
	configTime, err := proto.BlobCreatedAtUnix(encrypted)
	if err != nil {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
	}
	activeConfig, err := configAtUnix(int64(configTime))
	if err != nil {
		return proto.SyncBlobID{}, proto.EncryptedMessage{}, err
	}
	return proto.ParseAndValidateBlobAtUnix(blobPayload, activeConfig, configTime)
}

func sourceCheckRandomRank(root *proto.MessageIndexNode) uint32 {
	size := sourceCheckSubtreeSize(root)
	if size <= 1 {
		return 0
	}
	return uint32(rand.Int63n(int64(size)))
}

func sourceCheckSubtreeSize(node *proto.MessageIndexNode) uint32 {
	if node.Leaf != nil {
		return 1
	}
	return node.Branch.ChildrenCount
}

func sourceCheckTTLBounds(node *proto.MessageIndexNode) (uint32, uint32) {
	if node.Leaf != nil {
		return node.Leaf.TTL, node.Leaf.TTL
	}
	return node.Branch.MinTTL, node.Branch.MaxTTL
}

func checkSourceChildSlot(parentPrefix string, slot int, child *proto.MessageIndexNode) error {
	expected := parentPrefix + string("0123456789abcdef"[slot])
	if child.Leaf != nil {
		if !syncPrefixMatchesLeaf(expected, child.Leaf.SyncBlobID) {
			return sourceCheckInvalid("leaf %s does not belong to parent slot %q", child.Leaf.SyncBlobID.Hex(), expected)
		}
		return nil
	}
	if child.Branch == nil {
		return sourceCheckInvalid("message index child must be leaf or branch")
	}
	if len(child.Branch.Prefix) <= len(parentPrefix) || !strings.HasPrefix(child.Branch.Prefix, expected) {
		return sourceCheckInvalid("branch prefix %q does not belong to parent slot %q", child.Branch.Prefix, expected)
	}
	return nil
}

func sourceCheckInvalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", proto.ErrSyncSourceInvalidResponse, fmt.Sprintf(format, args...))
}
