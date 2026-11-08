package syncengine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func importLeaf(ctx context.Context, validateBlob BlobValidator, leaf proto.MessageIndexLeaf, from, to *source) error {
	startedAt := time.Now()
	result := "error"
	defer func() {
		syncSourceOperationDurationMetric.WithLabelValues(from.ID(), "import_leaf", result).Observe(time.Since(startedAt).Seconds())
	}()
	ctx = context.WithValue(ctx, blobPurposeKey{}, BlobReadSync)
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
		result = "expired"
		return nil
	}
	if err != nil {
		result = "invalid"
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

	inserted := false
	if local, ok := to.Source.(interface {
		storeValidatedBlob(context.Context, proto.SyncBlob, proto.EncryptedMessage) (bool, error)
	}); ok {
		inserted, err = local.storeValidatedBlob(ctx, *blob, encrypted)
		result = "duplicate"
		if inserted {
			result = "imported"
		}
	} else {
		err = to.Push(ctx, *blob)
		result = "exported"
	}
	if err != nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "storage_error").Add(1)
		result = syncMetricResult(err)
		return err
	}
	syncSourceBlobsMetric.WithLabelValues(from.ID(), result).Add(1)
	if inserted {
		from.increaseRatingConst(ratingGoodBlobReceived)
	}
	return nil
}
