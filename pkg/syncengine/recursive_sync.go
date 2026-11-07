package syncengine

import (
	"context"
	"errors"
	"fmt"
	"github.com/waus/ddm-go/pkg/proto"
	"strings"
	"time"
)

func recursiveSync(ctx context.Context, validateBlob BlobValidator, prefix string, node *proto.MessageIndexNode, from, to *source, remaining *int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if remaining != nil && *remaining <= 0 {
		return nil
	}
	if err := node.Validate(); err != nil {
		return sourceCheckInvalid("validate index node: %v", err)
	}
	existing, err := to.GetMessageIndexNode(ctx, node.Hash())
	if err != nil {
		return err
	}
	if existing != nil {
		syncSourceNodesMetric.WithLabelValues(from.ID(), syncNodeType(node), "cached").Inc()
		return nil
	}

	if node.Leaf != nil {
		if !syncPrefixMatchesLeaf(prefix, node.Leaf.SyncBlobID) {
			syncSourceNodesMetric.WithLabelValues(from.ID(), "leaf", "prefix_mismatch").Inc()
			return nil
		}
		syncSourceNodesMetric.WithLabelValues(from.ID(), "leaf", "candidate").Inc()
		if remaining != nil {
			*remaining = *remaining - 1
		}
		return importLeaf(ctx, validateBlob, *node.Leaf, from, to)
	}
	children, err := checkSourceLoadChildren(ctx, from, *node.Branch)
	if err != nil {
		return err
	}
	for _, child := range children {
		if child == nil {
			continue
		}
		if child.Branch != nil && !strings.HasPrefix(child.Branch.Prefix, prefix) && !strings.HasPrefix(prefix, child.Branch.Prefix) {
			continue
		}
		syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "walk").Inc()
		if err := recursiveSync(ctx, validateBlob, prefix, child, from, to, remaining); err != nil {
			return err
		}
		if remaining != nil && *remaining <= 0 {
			return nil
		}
	}

	return nil
}

func importLeaf(ctx context.Context, validateBlob BlobValidator, leaf proto.MessageIndexLeaf, from, to *source) error {
	startedAt := time.Now()
	result := "error"
	defer func() {
		syncSourceOperationDurationMetric.WithLabelValues(from.ID(), "import_leaf", result).Observe(time.Since(startedAt).Seconds())
	}()
	results, err := from.getSyncBlobs(ctx, []proto.SyncBlobID{leaf.SyncBlobID})
	if err != nil {
		result = syncMetricResult(err)
		return err
	}
	if len(results) != 1 {
		from.decreaseRatingMul(ratingReceivedSomethingStrange)
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "result_count_mismatch").Add(1)
		result = "result_count_mismatch"
		return fmt.Errorf("sync source %s returned %d sync blobs, want 1", from.ID(), len(results))
	}
	blob := results[0]
	if blob == nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "missing").Add(1)
		result = "missing"
		return fmt.Errorf("%w: sync blob %s", proto.ErrSyncSourceUnavailable, leaf.SyncBlobID.Hex())
	}
	syncSourceBlobsMetric.WithLabelValues(from.ID(), "received").Add(1)
	if blob.ID != leaf.SyncBlobID {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "id_mismatch").Add(1)
		result = "id_mismatch"
		return fmt.Errorf("sync source %s returned sync blob %s, want %s", from.ID(), blob.ID.Hex(), leaf.SyncBlobID.Hex())
	}
	blobID, encrypted, err := validateBlob(blob.Payload)
	if errors.Is(err, proto.ErrSyncBlobExpired) {
		return nil
	}
	if err != nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "invalid").Add(1)
		return fmt.Errorf("validate imported sync blob %s: %w", leaf.SyncBlobID.Hex(), err)
	}
	if blobID != leaf.SyncBlobID {
		from.decreaseRatingMul(ratingInvalidBlobReceived)
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "id_mismatch").Add(1)
		result = "id_mismatch"
		return fmt.Errorf("validated sync blob id %s does not match tree leaf %s", blobID.Hex(), leaf.SyncBlobID.Hex())
	}
	if encrypted.ExpiresTime != leaf.TTL {
		from.decreaseRatingMul(ratingInvalidBlobReceived)
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "ttl_mismatch").Add(1)
		result = "ttl_mismatch"
		return fmt.Errorf("sync blob %s ttl mismatch: tree=%d blob=%d", blobID.Hex(), leaf.TTL, encrypted.ExpiresTime)
	}

	if local, ok := to.Source.(interface {
		storeValidatedBlob(context.Context, proto.SyncBlob, proto.EncryptedMessage) error
	}); ok {
		err = local.storeValidatedBlob(ctx, *blob, encrypted)
	} else {
		err = to.Push(ctx, *blob)
	}
	if err != nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "storage_error").Add(1)
		result = syncMetricResult(err)
		return err
	}
	syncSourceBlobsMetric.WithLabelValues(from.ID(), "imported").Add(1)
	from.increaseRatingConst(ratingGoodBlobReceived)
	result = "imported"
	return nil
}

func syncPrefixMatchesLeaf(syncPrefix string, id proto.SyncBlobID) bool {
	if syncPrefix == "" {
		return true
	}
	return strings.HasPrefix(id.Hex(), syncPrefix)
}

func syncNodeType(node *proto.MessageIndexNode) string {
	if node == nil {
		return "unknown"
	}
	if node.Leaf != nil {
		return "leaf"
	}
	return "branch"
}
