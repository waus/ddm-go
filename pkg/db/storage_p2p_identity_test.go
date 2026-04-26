package db

import (
	"context"
	"path/filepath"
	"testing"
)

func TestGetP2PIdentityPrivateKeyReturnsNilWhenIdentityIsMissing(t *testing.T) {
	t.Parallel()

	storage, err := OpenStorage(filepath.Join(t.TempDir(), FileName))
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	privateKey, err := storage.GetP2PIdentityPrivateKey(context.Background())
	if err != nil {
		t.Fatalf("get p2p private key: %v", err)
	}
	if privateKey != nil {
		t.Fatal("expected no stored p2p private key")
	}
}

func TestUpsertP2PIdentityPrivateKeyOverwritesExistingValue(t *testing.T) {
	t.Parallel()

	storage, err := OpenStorage(filepath.Join(t.TempDir(), FileName))
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	first := []byte("first-private-key")
	if err := storage.UpsertP2PIdentityPrivateKey(context.Background(), first); err != nil {
		t.Fatalf("upsert first p2p private key: %v", err)
	}

	storedFirst, err := storage.GetP2PIdentityPrivateKey(context.Background())
	if err != nil {
		t.Fatalf("read first p2p private key: %v", err)
	}
	if string(storedFirst) != string(first) {
		t.Fatalf("unexpected first p2p private key: got %q want %q", string(storedFirst), string(first))
	}

	second := []byte("second-private-key")
	if err := storage.UpsertP2PIdentityPrivateKey(context.Background(), second); err != nil {
		t.Fatalf("upsert second p2p private key: %v", err)
	}

	storedSecond, err := storage.GetP2PIdentityPrivateKey(context.Background())
	if err != nil {
		t.Fatalf("read second p2p private key: %v", err)
	}
	if string(storedSecond) != string(second) {
		t.Fatalf("unexpected second p2p private key: got %q want %q", string(storedSecond), string(second))
	}
}
