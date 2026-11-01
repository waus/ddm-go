package http

import "time"

const ProtocolName = "http"

const (
	syncSourceDebugIndexPath = "/debug/"
	syncSourceDebugRootPath  = "/debug/root"
	syncSourceDebugNodePath  = "/debug/node/"
	syncSourceDebugBlobPath  = "/debug/blob/"

	maxSyncBlobLookupRequestIDs       = 4096
	maxSyncBlobLookupResponseBytes    = 8 * 1024 * 1024
	maxSyncBlobLookupPayloadBytes     = 2 * 1024 * 1024
	maxSyncBlobPushRequestBytes       = 6 * 1024 * 1024
	syncSourceHTTPShutdownGracePeriod = 5 * time.Second
	syncSourceHTTPReadHeaderTimeout   = 5 * time.Second
	syncSourceHTTPReadTimeout         = 15 * time.Second
	syncSourceHTTPWriteTimeout        = 15 * time.Second
	syncSourceHTTPIdleTimeout         = 60 * time.Second
)

const (
	syncSourceClientTimeout             = 15 * time.Second
	syncSourceClientResponseReadTimeout = 8 * time.Second
	syncSourceClientMaxBodyBytes        = 10 * 1024 * 1024
	syncSourceClientMaxErrorBodyBytes   = 8 * 1024
)
