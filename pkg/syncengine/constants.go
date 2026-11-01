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
	reverseSyncPushLimit   = 5
	sourceSaveInterval     = time.Minute
	sourceOnlineWindow     = time.Hour
	sourceOfflineStartup   = time.Hour
	sourceRetention        = 48 * time.Hour
)
