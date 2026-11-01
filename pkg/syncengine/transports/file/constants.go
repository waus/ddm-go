package file

import "github.com/waus/ddm-go/pkg/proto"

const (
	ProtocolName                    = "file"
	messageIndexChildSlotCount      = 16
	childrenHashesEncodedByteLength = messageIndexChildSlotCount * proto.MessageIndexNodeIDSize
	sqliteHeaderMagic               = "SQLite format 3\x00"
)

const (
	queryCreateBlobsTable = `
CREATE TABLE IF NOT EXISTS blobs (
	blob_id BLOB PRIMARY KEY,
	expires_at INTEGER NOT NULL,
	leaf_node_id BLOB NOT NULL,
	blob BLOB NOT NULL
);`
	queryCreateBranchesTable = `
CREATE TABLE IF NOT EXISTS branches (
	branch_id BLOB PRIMARY KEY,
	prefix TEXT NOT NULL,
	children_count INTEGER NOT NULL,
	min_expires_at INTEGER NOT NULL,
	max_expires_at INTEGER NOT NULL,
	children_hashes BLOB NOT NULL
);`
	querySetFileJournalModeMemory = `PRAGMA journal_mode=MEMORY;`
	querySetFileTempStoreMemory   = `PRAGMA temp_store=MEMORY;`
	queryDeleteExpiredBlobs       = `
DELETE FROM blobs
WHERE expires_at < ?;
`
	queryDeleteExpiredBranches = `
DELETE FROM branches
WHERE max_expires_at < ?;
`
	queryBlobByID = `
SELECT blob_id, blob
FROM blobs
WHERE blob_id = ? AND expires_at > ?;
`
	queryLeafByNodeID = `
SELECT blob_id, expires_at
FROM blobs
WHERE leaf_node_id = ? AND expires_at > ?;
`
	queryBranchByNodeID = `
SELECT prefix, children_count, min_expires_at, max_expires_at, children_hashes
FROM branches
WHERE branch_id = ? AND max_expires_at > ?;
`
	queryLiveRoot = `
SELECT branch_id, prefix
FROM branches
WHERE max_expires_at > ?
ORDER BY length(prefix), prefix
LIMIT 1;
`
	queryInsertBlob = `
INSERT INTO blobs(blob_id, expires_at, leaf_node_id, blob)
VALUES(?, ?, ?, ?)
ON CONFLICT(blob_id) DO NOTHING;
`
	queryInsertBranch = `
INSERT INTO branches(branch_id, prefix, children_count, min_expires_at, max_expires_at, children_hashes)
VALUES(?, ?, ?, ?, ?, ?)
ON CONFLICT(branch_id) DO NOTHING;
`
	queryDeleteBranchesByIDsPrefix = `
DELETE FROM branches
WHERE branch_id IN (
`
	queryDeleteBranchesByIDsSuffix = `
);
`
)
