package model

import "time"

const (
	MessageStateReceived  = "rcv"
	MessageStateCreated   = "new"
	MessageStatePowSynced = "pws"
	MessageStateDelivered = "dlv"

	SyncBlobSourceLocal    = "local"
	SyncBlobSourceImported = "imported"
)

const (
	SyncSourceFlagNone        SyncSourceFlags = 0
	SyncSourceFlagSupportTree SyncSourceFlags = 1 << iota
	SyncSourceFlagSupportStreaming
	SyncSourceFlagSupportPeerExchange
	SyncSourceFlagWritable
)

const (
	blobStorageRootRetention = 10 * time.Minute
	blobStorageGcInterval    = 5 * time.Second
)

const (
	messageIndexNodeKindBranch messageIndexNodeKind = iota
	messageIndexNodeKindLeaf
)
