package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

type Storage struct {
	db *sql.DB
}

type rowScanFunc func(dest ...any) error

type tableSchema struct {
	name            string
	createStatement string
	indexStatements []string
}

type OutdatedSchemaError struct {
	Table  string
	Column string
}

func (e *OutdatedSchemaError) Error() string {
	return fmt.Sprintf("database schema is outdated: missing %s.%s", e.Table, e.Column)
}

func OpenStorage(dbPath string) (*Storage, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetConnMaxIdleTime(0)
	db.SetConnMaxLifetime(0)

	s := &Storage{db: db}
	if err := s.initSchema(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.ensureDefaultConfigRecord(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := ensurePrivateDBFiles(dbPath); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Storage) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Storage) initSchema(ctx context.Context) error {
	for _, schema := range storageSchema {
		if _, err := s.db.ExecContext(ctx, schema.createStatement); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
		for _, idxStmt := range schema.indexStatements {
			if _, err := s.db.ExecContext(ctx, idxStmt); err != nil {
				return fmt.Errorf("apply schema: %w", err)
			}
		}
	}
	return nil
}

func parseStoredTime(raw string, label string) (time.Time, error) {
	parsed, err := time.Parse(timeLayoutRFC9, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse %s: %w", label, err)
	}
	return parsed.UTC(), nil
}
