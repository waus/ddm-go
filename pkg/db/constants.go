package db

import "time"

const (
	FileName       = "ddmdb.sqlite"
	timeLayoutRFC9 = time.RFC3339Nano
)

const (
	queryPendingOutgoing = `SELECT q.blob_id FROM sync_outgoing q JOIN sync_blobs b ON b.blob_id=q.blob_id
WHERE b.expires_at > ? AND q.next_attempt <= ?
AND (SELECT COUNT(*) FROM sync_deliveries d WHERE d.blob_id=q.blob_id) < ?
ORDER BY q.next_attempt, q.blob_id LIMIT ?`
	queryOutgoingPeers       = `SELECT peer_id FROM sync_deliveries WHERE blob_id=? ORDER BY peer_id`
	queryMarkOutgoingAttempt = `UPDATE sync_outgoing SET next_attempt=? WHERE blob_id=?`
	queryConfirmOutgoing     = `INSERT OR IGNORE INTO sync_deliveries(blob_id,peer_id) VALUES (?,?)`
)
