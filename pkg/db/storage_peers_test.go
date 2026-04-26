package db

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/model"
)

func TestUpsertPeersStoresAndUpdatesPeerMetadata(t *testing.T) {
	t.Parallel()

	storage, err := OpenStorage(filepath.Join(t.TempDir(), FileName))
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	createdAt := time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC)
	firstOnlineAt := createdAt.Add(time.Minute)
	peer := model.Peer{
		ID:           "peer-a",
		CreatedAt:    createdAt,
		LastOnlineAt: firstOnlineAt,
		Rating:       1.25,
	}
	if err := storage.UpsertPeers(context.Background(), []model.Peer{peer}); err != nil {
		t.Fatalf("upsert peer: %v", err)
	}

	secondOnlineAt := createdAt.Add(2 * time.Minute)
	peer.CreatedAt = createdAt.Add(time.Hour)
	peer.LastOnlineAt = secondOnlineAt
	peer.Rating = 1.5
	if err := storage.UpsertPeers(context.Background(), []model.Peer{peer}); err != nil {
		t.Fatalf("upsert updated peer: %v", err)
	}

	peers, err := storage.ListPeers(context.Background())
	if err != nil {
		t.Fatalf("list peers: %v", err)
	}
	stored := findTestPeer(peers, peer.ID)
	if stored == nil {
		t.Fatal("expected stored peer")
	}
	if !stored.CreatedAt.Equal(createdAt) {
		t.Fatalf("created_at = %s, want %s", stored.CreatedAt, createdAt)
	}
	if !stored.LastOnlineAt.Equal(secondOnlineAt) {
		t.Fatalf("last_online_at = %s, want %s", stored.LastOnlineAt, secondOnlineAt)
	}
	if stored.Rating != peer.Rating {
		t.Fatalf("rating = %v, want %v", stored.Rating, peer.Rating)
	}
}

func TestDeletePeersLastOnlineBeforeRemovesOnlyOldOnlinePeers(t *testing.T) {
	t.Parallel()

	storage, err := OpenStorage(filepath.Join(t.TempDir(), FileName))
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	now := time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC)
	peers := []model.Peer{
		{ID: "stale", CreatedAt: now.Add(-72 * time.Hour), LastOnlineAt: now.Add(-49 * time.Hour), Rating: 1},
		{ID: "fresh", CreatedAt: now.Add(-72 * time.Hour), LastOnlineAt: now.Add(-47 * time.Hour), Rating: 1},
	}
	if err := storage.UpsertPeers(context.Background(), peers); err != nil {
		t.Fatalf("upsert peers: %v", err)
	}

	deleted, err := storage.DeletePeersLastOnlineBefore(context.Background(), now.Add(-48*time.Hour))
	if err != nil {
		t.Fatalf("delete stale peers: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1", deleted)
	}

	peers, err = storage.ListPeers(context.Background())
	if err != nil {
		t.Fatalf("list peers: %v", err)
	}
	stored := findTestPeer(peers, "fresh")
	if stored == nil {
		t.Fatal("expected fresh peer to remain")
	}

	if stale := findTestPeer(peers, "stale"); stale != nil {
		t.Fatal("expected stale peer to be deleted")
	}
}

func findTestPeer(peers []model.Peer, id string) *model.Peer {
	for idx := range peers {
		if peers[idx].ID == id {
			return &peers[idx]
		}
	}
	return nil
}
