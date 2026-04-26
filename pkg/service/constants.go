package service

import "time"

const (
	outboxQueueSize = 1024
)

const (
	MailboxInbox  Mailbox = "inbox"
	MailboxOutbox Mailbox = "outbox"
)

const (
	ratingDefault                  = 1.0
	ratingGoodBlobReceived         = 0.1 //add
	ratingInvalidBlobReceived      = 5   //divide
	ratingReceivedSomethingStrange = 2   //divide
)

const (
	syncWorkerCount        = 10
	reverseSyncPushLimit   = 5
	sourceSaveInterval     = time.Minute
	sourceOnlineWindow     = time.Hour
	sourceOfflineStartup   = time.Hour
	sourceRetention        = 48 * time.Hour
	statusActivePeerWindow = time.Minute
	statusKnownPeerWindow  = 30 * 24 * time.Hour
	reliableRetryStartup   = time.Minute
	reliableRetryInterval  = 10 * time.Minute
	ttlJitterDivisor       = 10
	expiresJitterDivisor   = 20
	maxTimeDuration        = time.Duration(1<<63 - 1)
)
