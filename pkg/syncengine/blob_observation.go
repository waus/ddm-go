package syncengine

import "context"

// BlobReadPurpose identifies the algorithm responsible for a payload request.
type BlobReadPurpose string
type blobPurposeKey struct{}

func ReadPurpose(ctx context.Context) BlobReadPurpose {
	purpose, _ := ctx.Value(blobPurposeKey{}).(BlobReadPurpose)
	if purpose == "" {
		return BlobReadUnspecified
	}
	return purpose
}
