package syncengine

import "time"

const (
	ratingDefault                  = 1.0
	ratingGoodBlobReceived         = 0.1
	ratingInvalidBlobReceived      = 5
	ratingReceivedSomethingStrange = 2
)

const (
	syncWorkerCount        = 10
	sourceCheckSampleCount = 20
	sourceSaveInterval     = time.Minute
	sourceOnlineWindow     = time.Hour
	sourceOfflineStartup   = time.Hour
	sourceRetention        = 48 * time.Hour
)

const (
	TargetShardLeaves     uint32 = 100000
	OutgoingReplicaTarget        = 3
	OutgoingBatchSize            = 16
	OutgoingRetryInterval        = 30 * time.Second
)

// MinSplit and MaxSplit bound the maintained prefix depth in nibbles.
const (
	MinSplit = 0
	MaxSplit = 8
)

const ShardReassessmentInterval = 10 * time.Minute

const (
	BlobReadUnspecified BlobReadPurpose = "unspecified"
	BlobReadSync        BlobReadPurpose = "sync"
	BlobReadSample      BlobReadPurpose = "sample"
	BlobReadReplica     BlobReadPurpose = "replica_probe"
)
