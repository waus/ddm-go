package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func scanSyncBlobIndexRecord(scan rowScanFunc, scanLabel string) (model.SyncBlobIndexRecord, error) {
	var (
		record    model.SyncBlobIndexRecord
		rawBlobID []byte
	)
	if err := scan(&rawBlobID, &record.ExpiresAt); err != nil {
		return model.SyncBlobIndexRecord{}, fmt.Errorf("%s: %w", scanLabel, err)
	}
	if len(rawBlobID) != proto.SyncBlobIDSize {
		return model.SyncBlobIndexRecord{}, fmt.Errorf("sync blob id must be %d bytes, got %d", proto.SyncBlobIDSize, len(rawBlobID))
	}

	record.BlobID = proto.SyncBlobID(rawBlobID)
	return record, nil
}

func (s *Storage) InsertSyncBlob(ctx context.Context, blob model.SyncBlob) (bool, error) {
	const q = `
	INSERT OR IGNORE INTO sync_blobs(
		blob_id, blob, source, expires_at
	)
	VALUES (?, ?, ?, ?);
	`
	result, err := s.db.ExecContext(
		ctx,
		q,
		blob.BlobID[:],
		blob.Blob,
		blob.Source,
		blob.ExpiresAt,
	)
	if err != nil {
		return false, fmt.Errorf("insert sync blob: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("sync blob rows affected: %w", err)
	}
	return affected == 1, nil
}

func (s *Storage) GetSyncBlobByID(ctx context.Context, blobID proto.SyncBlobID) (*model.SyncBlob, error) {
	const q = `
	SELECT blob_id, blob, source, expires_at
	FROM sync_blobs
	WHERE blob_id = ?;
	`

	var (
		blob      model.SyncBlob
		rawBlobID []byte
	)
	err := s.db.QueryRowContext(ctx, q, blobID[:]).Scan(&rawBlobID, &blob.Blob, &blob.Source, &blob.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get sync blob by id: %w", err)
	}

	if len(rawBlobID) != proto.SyncBlobIDSize {
		return nil, fmt.Errorf("sync blob id must be %d bytes, got %d", proto.SyncBlobIDSize, len(rawBlobID))
	}
	blob.BlobID = proto.SyncBlobID(rawBlobID)
	return &blob, nil
}

func (s *Storage) ListSyncBlobsByStreamPrefix(ctx context.Context, prefix string) ([]model.SyncBlob, error) {
	const q = `
	SELECT blob_id, blob, source, expires_at
	FROM sync_blobs
	ORDER BY blob_id ASC;
	`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query sync blobs: %w", err)
	}
	defer rows.Close()

	var out []model.SyncBlob
	for rows.Next() {
		var blob model.SyncBlob
		var rawBlobID []byte
		if err := rows.Scan(&rawBlobID, &blob.Blob, &blob.Source, &blob.ExpiresAt); err != nil {
			return nil, fmt.Errorf("scan sync blob: %w", err)
		}
		if len(rawBlobID) != proto.SyncBlobIDSize {
			return nil, fmt.Errorf("sync blob id must be %d bytes, got %d", proto.SyncBlobIDSize, len(rawBlobID))
		}
		blob.BlobID = proto.SyncBlobID(rawBlobID)
		streamID := proto.StreamID(uint32(blob.BlobID[0])<<24 | uint32(blob.BlobID[1])<<16 | uint32(blob.BlobID[2])<<8 | uint32(blob.BlobID[3]))
		if streamID.MatchesPrefix(prefix) {
			out = append(out, blob)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate sync blobs: %w", err)
	}
	return out, nil
}

func (s *Storage) ListSyncBlobIndexRecords(ctx context.Context) ([]model.SyncBlobIndexRecord, error) {
	const q = `
	SELECT blob_id, expires_at
	FROM sync_blobs;
	`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query sync blob index records: %w", err)
	}
	defer rows.Close()

	var out []model.SyncBlobIndexRecord
	for rows.Next() {
		record, err := scanSyncBlobIndexRecord(rows.Scan, "scan sync blob index record")
		if err != nil {
			return nil, err
		}
		out = append(out, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate sync blob index records: %w", err)
	}
	return out, nil
}

func (s *Storage) DeleteExpiredSyncBlobs(ctx context.Context, now uint32) (int, error) {
	const q = `
	DELETE FROM sync_blobs
	WHERE expires_at <= ?;
	`
	result, err := s.db.ExecContext(ctx, q, now)
	if err != nil {
		return 0, fmt.Errorf("delete expired sync blobs: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("expired sync blob rows affected: %w", err)
	}
	return int(rowsAffected), nil
}

func (s *Storage) DeleteSyncBlobByID(ctx context.Context, blobID proto.SyncBlobID) error {
	const q = `
	DELETE FROM sync_blobs
	WHERE blob_id = ?;
	`
	if _, err := s.db.ExecContext(ctx, q, blobID[:]); err != nil {
		return fmt.Errorf("delete sync blob by id: %w", err)
	}
	return nil
}
