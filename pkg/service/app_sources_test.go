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

	service.syncWorker.sources.mutex.Lock()
	defer service.syncWorker.sources.mutex.Unlock()
	if len(service.syncWorker.sources.sources) != 1 {
		t.Fatalf("source count = %d, want 1", len(service.syncWorker.sources.sources))
	}
	if _, ok := service.syncWorker.sources.sources[upstream]; !ok {
		t.Fatalf("expected source %q in pool", upstream)
	}
}

func TestAddSourceRejectsHTTPUpstreamWithoutHTTPServer(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	if err := service.AddSource(context.Background(), "http://127.0.0.1:8080"); err == nil {
		t.Fatal("expected http source to be rejected without http server")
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

func TestFileServerRegisteredForDiscovery(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	servers := service.syncWorker.peerDiscroveryServers()
	if len(servers) != 1 {
		t.Fatalf("discovery server count = %d, want 1", len(servers))
	}
	if got := servers[0].ProtocolName(); got != "file" {
		t.Fatalf("discovery server protocol = %q, want file", got)
	}
}
