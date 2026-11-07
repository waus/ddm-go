package db

import (
	"context"
	"github.com/waus/ddm-go/pkg/proto"
)

func (s *Storage) PendingOutgoing(ctx context.Context, now uint32, limit, replicas int) ([]proto.SyncBlobID, error) {
	rows, err := s.db.QueryContext(ctx, queryPendingOutgoing, now, now, replicas, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []proto.SyncBlobID
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if len(raw) != proto.SyncBlobIDSize {
			return nil, proto.ErrSyncSourceInvalidResponse
		}
		out = append(out, proto.SyncBlobID(raw))
	}
	return out, rows.Err()
}
func (s *Storage) OutgoingPeers(ctx context.Context, id proto.SyncBlobID) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, queryOutgoingPeers, id[:])
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var peer string
		if err := rows.Scan(&peer); err != nil {
			return nil, err
		}
		out = append(out, peer)
	}
	return out, rows.Err()
}
func (s *Storage) MarkOutgoingAttempt(ctx context.Context, id proto.SyncBlobID, next uint32) error {
	_, err := s.db.ExecContext(ctx, queryMarkOutgoingAttempt, next, id[:])
	return err
}
func (s *Storage) ConfirmOutgoing(ctx context.Context, id proto.SyncBlobID, peer string) error {
	_, err := s.db.ExecContext(ctx, queryConfirmOutgoing, id[:], peer)
	return err
}
