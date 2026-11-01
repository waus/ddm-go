package service

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
)

func TestAddSourceAcceptsFileUpstreamWithoutP2PDaemon(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	dbPath := filepath.Join(t.TempDir(), "upstream.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.Exec(`
CREATE TABLE blobs (
	blob_id BLOB PRIMARY KEY,
	expires_at INTEGER NOT NULL,
	leaf_node_id BLOB NOT NULL,
	blob BLOB NOT NULL
);`); err != nil {
		_ = db.Close()
		t.Fatalf("create blobs table: %v", err)
	}
	if _, err := db.Exec(`
CREATE TABLE branches (
	branch_id BLOB PRIMARY KEY,
	prefix TEXT NOT NULL,
	children_count INTEGER NOT NULL,
	min_expires_at INTEGER NOT NULL,
	max_expires_at INTEGER NOT NULL,
	children_hashes BLOB NOT NULL
);`); err != nil {
		_ = db.Close()
		t.Fatalf("create branches table: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close sqlite: %v", err)
	}

	upstream := (&url.URL{Scheme: "file", Path: dbPath}).String()
	if err := service.AddSource(context.Background(), upstream); err != nil {
		t.Fatalf("add file source: %v", err)
	}
}

func TestAddSourceAcceptsHTTPUpstreamWithoutHTTPServer(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	if err := service.AddSource(context.Background(), "http://127.0.0.1:8080"); err != nil {
		t.Fatalf("add HTTP source without listener: %v", err)
	}
}

func TestP2PTransportRestoreFailureDoesNotStartListener(t *testing.T) {
	t.Parallel()
	service := newTestService(t)
	defer func() { _ = service.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := service.StartP2PDaemon(ctx, "/ip4/127.0.0.1/tcp/0", false); err == nil {
		t.Fatal("expected canceled peer restoration to fail")
	}
	if servers := service.Status().ActiveServers; len(servers) != 0 {
		t.Fatalf("active servers = %v, want none after failed registration", servers)
	}
}

func TestAddSourceRejectsEmptyUpstream(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	if err := service.AddSource(context.Background(), "   "); err == nil {
		t.Fatal("expected empty upstream error")
	}
}

func TestAddSourceFileUpstreamCanBeQueriedBySyncWorker(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	dbPath := filepath.Join(t.TempDir(), "tree.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.Exec(`
CREATE TABLE blobs (
	blob_id BLOB PRIMARY KEY,
	expires_at INTEGER NOT NULL,
	leaf_node_id BLOB NOT NULL,
	blob BLOB NOT NULL
);`); err != nil {
		_ = db.Close()
		t.Fatalf("create blobs table: %v", err)
	}
	if _, err := db.Exec(`
CREATE TABLE branches (
	branch_id BLOB PRIMARY KEY,
	prefix TEXT NOT NULL,
	children_count INTEGER NOT NULL,
	min_expires_at INTEGER NOT NULL,
	max_expires_at INTEGER NOT NULL,
	children_hashes BLOB NOT NULL
);`); err != nil {
		_ = db.Close()
		t.Fatalf("create branches table: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close sqlite: %v", err)
	}

	upstream := (&url.URL{Scheme: "file", Path: dbPath}).String()
	if err := service.AddSource(context.Background(), upstream); err != nil {
		t.Fatalf("add file source: %v", err)
	}

	if _, err := service.syncWorker.GetConfigs(context.Background()); err != nil {
		t.Fatalf("sync worker configs should still work: %v", err)
	}
}

func TestBuiltinTransportsDoNotStartListeners(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	status := service.Status()
	if len(status.ActiveServers) != 0 {
		t.Fatalf("active servers = %v, want no listeners", status.ActiveServers)
	}
}
