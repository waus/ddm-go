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
	SyncSourceFlagSupportTree SyncSourceFlags = 1 << (iota - 1)
	SyncSourceFlagSupportStreaming
	SyncSourceFlagSupportPeerExchange
	SyncSourceFlagWritable
	SyncSourceFlagRouted
)

const (
	blobStorageRootRetention = 10 * time.Minute
)

const (
	messageIndexNodeKindBranch messageIndexNodeKind = iota
	messageIndexNodeKindLeaf
)
