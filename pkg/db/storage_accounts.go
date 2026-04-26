package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func scanAccount(scan rowScanFunc, scanLabel string) (model.Account, error) {
	var (
		account   model.Account
		streamID  int64
		createdAt string
	)
	if err := scan(
		&account.ID,
		&account.Name,
		&account.Address,
		&account.PublicKey,
		&account.PrivateKey,
		&streamID,
		&createdAt,
	); err != nil {
		return model.Account{}, fmt.Errorf("%s: %w", scanLabel, err)
	}
	account.StreamID = proto.StreamID(streamID)
	parsedCreatedAt, err := parseStoredTime(createdAt, "account created_at")
	if err != nil {
		return model.Account{}, err
	}
	account.CreatedAt = parsedCreatedAt
	return account, nil
}

func (s *Storage) CreateAccount(ctx context.Context, account model.Account) (*model.Account, error) {
	account.Name = strings.TrimSpace(account.Name)
	if account.Name == "" {
		return nil, fmt.Errorf("account name must not be empty")
	}
	account.Address = strings.TrimSpace(account.Address)
	if account.Address == "" {
		return nil, fmt.Errorf("account address must not be empty")
	}
	if len(account.PublicKey) == 0 {
		return nil, fmt.Errorf("account public key must not be empty")
	}
	if len(account.PrivateKey) == 0 {
		return nil, fmt.Errorf("account private key must not be empty")
	}
	if account.StreamID == 0 {
		return nil, fmt.Errorf("account stream id must not be empty")
	}
	if account.CreatedAt.IsZero() {
		account.CreatedAt = time.Now().UTC()
	} else {
		account.CreatedAt = account.CreatedAt.UTC()
	}

	exists, err := s.accountNameExists(ctx, account.Name)
	if err != nil {
		return nil, err
	}
	if exists {
		return nil, ErrAccountNameExists
	}

	const q = `
	INSERT INTO accounts(name, address, public_key, private_key, stream_id, created_at)
	VALUES(?, ?, ?, ?, ?, ?);
	`
	result, err := s.db.ExecContext(
		ctx,
		q,
		account.Name,
		account.Address,
		account.PublicKey,
		account.PrivateKey,
		int64(account.StreamID.Uint32()),
		account.CreatedAt.Format(timeLayoutRFC9),
	)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique constraint failed: accounts.name") {
			return nil, ErrAccountNameExists
		}
		return nil, fmt.Errorf("insert account: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return nil, fmt.Errorf("account id: %w", err)
	}
	account.ID = id
	return &account, nil
}

func (s *Storage) accountNameExists(ctx context.Context, name string) (bool, error) {
	const q = `SELECT 1 FROM accounts WHERE name = ? COLLATE NOCASE LIMIT 1;`
	var one int
	err := s.db.QueryRowContext(ctx, q, strings.TrimSpace(name)).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("query account name existence: %w", err)
	}
	return true, nil
}

func (s *Storage) ListAccounts(ctx context.Context) ([]model.Account, error) {
	const q = `
	SELECT id, name, address, public_key, private_key, stream_id, created_at
	FROM accounts
	ORDER BY id ASC;
	`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query accounts: %w", err)
	}
	defer rows.Close()

	var accounts []model.Account
	for rows.Next() {
		account, err := scanAccount(rows.Scan, "scan account")
		if err != nil {
			return nil, err
		}
		accounts = append(accounts, account)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate accounts: %w", err)
	}
	return accounts, nil
}

func (s *Storage) GetAccountByAddress(ctx context.Context, address string) (*model.Account, error) {
	const q = `
	SELECT id, name, address, public_key, private_key, stream_id, created_at
	FROM accounts
	WHERE address = ?;
	`
	acc, err := scanAccount(s.db.QueryRowContext(ctx, q, address).Scan, "get account by address")
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &acc, nil
}

func (s *Storage) GetAccountByName(ctx context.Context, name string) (*model.Account, error) {
	const q = `
	SELECT id, name, address, public_key, private_key, stream_id, created_at
	FROM accounts
	WHERE name = ? COLLATE NOCASE;
	`
	acc, err := scanAccount(s.db.QueryRowContext(ctx, q, strings.TrimSpace(name)).Scan, "get account by name")
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &acc, nil
}

func (s *Storage) ListAccountsByStreamID(ctx context.Context, streamID proto.StreamID) ([]model.Account, error) {
	const q = `
	SELECT id, name, address, public_key, private_key, stream_id, created_at
	FROM accounts
	WHERE stream_id = ?
	ORDER BY id ASC;
	`
	rows, err := s.db.QueryContext(ctx, q, int64(streamID.Uint32()))
	if err != nil {
		return nil, fmt.Errorf("query accounts by stream: %w", err)
	}
	defer rows.Close()

	var out []model.Account
	for rows.Next() {
		account, err := scanAccount(rows.Scan, "scan account by stream")
		if err != nil {
			return nil, err
		}
		out = append(out, account)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate accounts by stream: %w", err)
	}
	return out, nil
}
