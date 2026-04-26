package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/waus/ddm-go/pkg/model"
)

func (s *Storage) UpsertPeers(ctx context.Context, peers []model.Peer) error {
	if len(peers) == 0 {
		return nil
	}
	const q = `
	INSERT INTO peers(id, created_at, last_online_at, rating)
	VALUES (?, ?, ?, ?)
	ON CONFLICT(id) DO UPDATE SET
		last_online_at = excluded.last_online_at,
		rating = excluded.rating;
	`
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin peer upsert: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, q)
	if err != nil {
		return fmt.Errorf("prepare peer upsert: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	for _, peer := range peers {
		lastOnlineAt := sql.NullString{}
		if !peer.LastOnlineAt.IsZero() {
			lastOnlineAt.Valid = true
			lastOnlineAt.String = peer.LastOnlineAt.UTC().Format(timeLayoutRFC9)
		}
		if _, err := stmt.ExecContext(
			ctx,
			peer.ID,
			peer.CreatedAt.UTC().Format(timeLayoutRFC9),
			lastOnlineAt,
			peer.Rating,
		); err != nil {
			return fmt.Errorf("upsert peer %q: %w", peer.ID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit peer upsert: %w", err)
	}
	return nil
}

func (s *Storage) ListPeers(ctx context.Context) ([]model.Peer, error) {
	const q = `
	SELECT id, created_at, last_online_at, rating
	FROM peers
	ORDER BY id ASC;
	`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query peers: %w", err)
	}
	defer rows.Close()

	var out []model.Peer
	for rows.Next() {
		peer, err := scanPeer(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, peer)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate peers: %w", err)
	}
	return out, nil
}

func scanPeer(scan rowScanFunc) (model.Peer, error) {
	var (
		peer          model.Peer
		createdAtRaw  string
		lastOnlineRaw sql.NullString
	)
	if err := scan(&peer.ID, &createdAtRaw, &lastOnlineRaw, &peer.Rating); err != nil {
		return model.Peer{}, fmt.Errorf("scan peer: %w", err)
	}
	createdAt, err := parseStoredTime(createdAtRaw, "peer created_at")
	if err != nil {
		return model.Peer{}, err
	}
	peer.CreatedAt = createdAt
	if lastOnlineRaw.Valid {
		lastOnlineAt, err := parseStoredTime(lastOnlineRaw.String, "peer last_online_at")
		if err != nil {
			return model.Peer{}, err
		}
		peer.LastOnlineAt = lastOnlineAt
	}
	return peer, nil
}

func (s *Storage) DeletePeersLastOnlineBefore(ctx context.Context, cutoff time.Time) (int, error) {
	const q = `
	DELETE FROM peers
	WHERE unixepoch(last_online_at) < unixepoch(?);
	`
	result, err := s.db.ExecContext(ctx, q, cutoff.UTC().Format(timeLayoutRFC9))
	if err != nil {
		return 0, fmt.Errorf("delete stale peers: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("stale peer rows affected: %w", err)
	}
	return int(rowsAffected), nil
}
