package db

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strconv"
	"strings"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

type migration struct {
	number int64
	name   string
	sql    string
}

func (s *Storage) migrate(ctx context.Context) error {
	migrations, err := loadMigrations()
	if err != nil {
		return err
	}
	if err := s.ensureSchemaVersionTable(ctx); err != nil {
		return err
	}

	var current int64
	var dirty bool
	if err := s.db.QueryRowContext(
		ctx,
		`SELECT number, dirty FROM schema_version LIMIT 1;`,
	).Scan(&current, &dirty); err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}
	if dirty {
		return fmt.Errorf("database schema migration is dirty at version %d", current)
	}
	if len(migrations) > 0 && current > migrations[len(migrations)-1].number {
		return fmt.Errorf(
			"database schema version %d is newer than supported version %d",
			current,
			migrations[len(migrations)-1].number,
		)
	}

	for _, migration := range migrations {
		if migration.number <= current {
			continue
		}
		if err := s.applyMigration(ctx, migration); err != nil {
			return err
		}
		current = migration.number
	}
	return nil
}

func (s *Storage) ensureSchemaVersionTable(ctx context.Context) error {
	if _, err := s.db.ExecContext(
		ctx,
		`CREATE TABLE IF NOT EXISTS schema_version (
			number INTEGER NOT NULL,
			dirty BOOLEAN NOT NULL
		);`,
	); err != nil {
		return fmt.Errorf("create schema version table: %w", err)
	}
	if _, err := s.db.ExecContext(
		ctx,
		`INSERT INTO schema_version(number, dirty)
		SELECT 0, FALSE
		WHERE NOT EXISTS (SELECT 1 FROM schema_version);`,
	); err != nil {
		return fmt.Errorf("initialize schema version: %w", err)
	}
	return nil
}

func (s *Storage) applyMigration(ctx context.Context, migration migration) error {
	if _, err := s.db.ExecContext(
		ctx,
		`UPDATE schema_version SET number = ?, dirty = TRUE;`,
		migration.number,
	); err != nil {
		return fmt.Errorf("mark migration %s dirty: %w", migration.name, err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration %s: %w", migration.name, err)
	}
	if _, err := tx.ExecContext(ctx, migration.sql); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("apply migration %s: %w", migration.name, err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE schema_version SET number = ?, dirty = FALSE;`,
		migration.number,
	); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("record migration %s: %w", migration.name, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migration %s: %w", migration.name, err)
	}
	return nil
}

func loadMigrations() ([]migration, error) {
	entries, err := fs.ReadDir(migrationFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	out := make([]migration, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		number, err := migrationNumber(entry.Name())
		if err != nil {
			return nil, err
		}
		raw, err := migrationFS.ReadFile(path.Join("migrations", entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		out = append(out, migration{
			number: number,
			name:   entry.Name(),
			sql:    string(raw),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].number < out[j].number
	})
	for idx := 1; idx < len(out); idx++ {
		if out[idx-1].number == out[idx].number {
			return nil, fmt.Errorf("duplicate migration number %d", out[idx].number)
		}
	}
	return out, nil
}

func migrationNumber(name string) (int64, error) {
	prefix, _, ok := strings.Cut(name, "_")
	if !ok {
		return 0, fmt.Errorf("migration %s must use NNNN_name.sql format", name)
	}
	number, err := strconv.ParseInt(prefix, 10, 64)
	if err != nil || number <= 0 {
		return 0, fmt.Errorf("migration %s has invalid number", name)
	}
	return number, nil
}

func schemaVersion(ctx context.Context, db *sql.DB) (int64, bool, error) {
	var number int64
	var dirty bool
	if err := db.QueryRowContext(
		ctx,
		`SELECT number, dirty FROM schema_version LIMIT 1;`,
	).Scan(&number, &dirty); err != nil {
		return 0, false, fmt.Errorf("read schema version: %w", err)
	}
	return number, dirty, nil
}
