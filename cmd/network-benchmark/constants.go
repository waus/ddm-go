package main

import "time"

const (
	memoryProtocol          = "mem://"
	defaultListen           = "127.0.0.1:9080"
	defaultLatencyMS        = 20
	maxNodes                = 10000
	maxSeedBlobs            = 1000000
	maxAddresses            = 256
	maxJobs                 = 10000
	maxTTLSeconds           = 30 * 24 * 60 * 60
	maxLatencyMS            = 60000
	maxRequestBytes         = 4 << 20
	profileBlockInterval    = time.Millisecond
	profileMutexFraction    = 100
	arrivalsCleanupInterval = time.Minute
	snapshotInterval        = 500 * time.Millisecond
	jobTick                 = 10 * time.Millisecond
	mcpVersion              = "2025-11-25"
)

const (
	messageNonceBytes = 8
	maxEvents         = 200
	maxJobIntervalMS  = 24 * 60 * 60 * 1000
	benchmarkConfig   = "network-benchmark-v1"
)

const maxMCPResponseBytes = 32 << 20
