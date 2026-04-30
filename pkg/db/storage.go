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
	if err := s.migrate(context.Background()); err != nil {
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

func parseStoredTime(raw string, label string) (time.Time, error) {
	parsed, err := time.Parse(timeLayoutRFC9, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse %s: %w", label, err)
	}
	return parsed.UTC(), nil
}
