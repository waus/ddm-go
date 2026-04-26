package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func (s *Storage) GetP2PIdentityPrivateKey(ctx context.Context) ([]byte, error) {
	const q = `
	SELECT private_key
	FROM p2p_identity
	WHERE singleton = 1;
	`
	var privateKey []byte
	if err := s.db.QueryRowContext(ctx, q).Scan(&privateKey); errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("query p2p identity: %w", err)
	}
	if len(privateKey) == 0 {
		return nil, fmt.Errorf("p2p private key must not be empty")
	}
	return append([]byte(nil), privateKey...), nil
}

func (s *Storage) UpsertP2PIdentityPrivateKey(ctx context.Context, privateKey []byte) error {
	if len(privateKey) == 0 {
		return fmt.Errorf("p2p private key must not be empty")
	}
	const q = `
	INSERT INTO p2p_identity(singleton, private_key, created_at, updated_at)
	VALUES(1, ?, ?, ?)
	ON CONFLICT(singleton) DO UPDATE SET
		private_key = excluded.private_key,
		updated_at = excluded.updated_at;
	`
	now := time.Now().UTC().Format(timeLayoutRFC9)
	if _, err := s.db.ExecContext(ctx, q, privateKey, now, now); err != nil {
		return fmt.Errorf("upsert p2p identity: %w", err)
	}

	return nil
}
