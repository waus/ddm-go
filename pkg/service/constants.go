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
	statusActivePeerWindow = time.Minute
	statusKnownPeerWindow  = 30 * 24 * time.Hour
	reliableRetryStartup   = time.Minute
	reliableRetryInterval  = 10 * time.Minute
	noiseGeneratorInterval = 20 * time.Minute
	noiseGeneratorTTL      = 24 * time.Hour
	noiseGeneratorMinBytes = 1
	noiseGeneratorMaxBytes = 16 * 1024
	ttlJitterDivisor       = 10
	maxTimeDuration        = time.Duration(1<<63 - 1)
)
