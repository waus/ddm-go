package main

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	"github.com/waus/ddm-go/pkg/syncengine"
)

type counters struct {
	pushDuplicates    atomic.Uint64
	repeatedResponses atomic.Uint64
	newImports        atomic.Uint64
	sentBlobs         atomic.Uint64
	receivedBlobs     atomic.Uint64
	duplicates        atomic.Uint64
	sentMessages      atomic.Uint64
	receivedMessages  atomic.Uint64
	deliveredMessages atomic.Uint64
	failedMessages    atomic.Uint64
}

type outgoing struct {
	next  uint32
	peers map[string]bool
}
type memoryStore struct {
	mu       sync.Mutex
	bytes    uint64
	prefixes map[string]int
	expires  map[uint32]map[proto.SyncBlobID]struct{}
	blobs    map[proto.SyncBlobID]model.SyncBlob
	peers    map[string]model.Peer
	outgoing map[proto.SyncBlobID]*outgoing
	imported func(context.Context, proto.SyncBlobID)
}

var _ syncengine.Storage = (*memoryStore)(nil)

func newMemoryStore(imported func(context.Context, proto.SyncBlobID)) *memoryStore {
	return &memoryStore{prefixes: make(map[string]int), expires: make(map[uint32]map[proto.SyncBlobID]struct{}), blobs: make(map[proto.SyncBlobID]model.SyncBlob), peers: make(map[string]model.Peer), outgoing: make(map[proto.SyncBlobID]*outgoing), imported: imported}
}
func (s *memoryStore) GetSyncBlobByID(_ context.Context, id proto.SyncBlobID) (*model.SyncBlob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.blobs[id]
	if !ok || b.ExpiresAt <= uint32(time.Now().Unix()) {
		return nil, nil
	}
	b.Blob = slices.Clone(b.Blob)
	return &b, nil
}
func (s *memoryStore) InsertSyncBlob(ctx context.Context, b model.SyncBlob) (bool, error) {
	s.mu.Lock()
	if _, ok := s.blobs[b.BlobID]; ok {
		s.mu.Unlock()
		return false, nil
	}
	b.Blob = slices.Clone(b.Blob)
	s.blobs[b.BlobID] = b
	s.bytes += uint64(len(b.Blob))
	s.prefixes[b.BlobID.Hex()[:2]]++
	if s.expires[b.ExpiresAt] == nil {
		s.expires[b.ExpiresAt] = make(map[proto.SyncBlobID]struct{})
	}
	s.expires[b.ExpiresAt][b.BlobID] = struct{}{}
	if b.Source == model.SyncBlobSourceLocal {
		s.outgoing[b.BlobID] = &outgoing{peers: make(map[string]bool)}
	}
	s.mu.Unlock()
	if b.Source == model.SyncBlobSourceImported {
		s.imported(ctx, b.BlobID)
	}
	return true, nil
}
func (s *memoryStore) DeleteSyncBlobByID(_ context.Context, id proto.SyncBlobID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleteBlob(id)
	return nil
}
func (s *memoryStore) DeleteExpiredSyncBlobs(_ context.Context, now uint32) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expire(now), nil
}

// Caller holds s.mu.
func (s *memoryStore) deleteBlob(id proto.SyncBlobID) {
	b, ok := s.blobs[id]
	if !ok {
		return
	}
	s.bytes -= uint64(len(b.Blob))
	prefix := id.Hex()[:2]
	s.prefixes[prefix]--
	if s.prefixes[prefix] == 0 {
		delete(s.prefixes, prefix)
	}
	delete(s.expires[b.ExpiresAt], id)
	if len(s.expires[b.ExpiresAt]) == 0 {
		delete(s.expires, b.ExpiresAt)
	}
	delete(s.blobs, id)
	delete(s.outgoing, id)
}

// Expiration buckets avoid scanning live blobs. Caller holds s.mu.
func (s *memoryStore) expire(now uint32) int {
	n := 0
	for expires, ids := range s.expires {
		if expires > now {
			continue
		}
		for id := range ids {
			s.deleteBlob(id)
			n++
		}
	}
	return n
}

func (s *memoryStore) ListSyncBlobIndexRecords(context.Context) ([]model.SyncBlobIndexRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]model.SyncBlobIndexRecord, 0, len(s.blobs))
	for _, b := range s.blobs {
		out = append(out, model.SyncBlobIndexRecord{BlobID: b.BlobID, ExpiresAt: b.ExpiresAt})
	}
	return out, nil
}
func (s *memoryStore) ListPeers(context.Context) ([]model.Peer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]model.Peer, 0, len(s.peers))
	for _, p := range s.peers {
		out = append(out, p)
	}
	return out, nil
}
func (s *memoryStore) UpsertPeers(_ context.Context, peers []model.Peer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range peers {
		s.peers[p.ID] = p
	}
	return nil
}
func (s *memoryStore) DeletePeersLastOnlineBefore(_ context.Context, cutoff time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, p := range s.peers {
		if p.LastOnlineAt.Before(cutoff) {
			delete(s.peers, id)
			n++
		}
	}
	return n, nil
}
func (s *memoryStore) PendingOutgoing(_ context.Context, now uint32, limit, replicas int) ([]proto.SyncBlobID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []proto.SyncBlobID{}
	for id, q := range s.outgoing {
		if q.next <= now && len(q.peers) < replicas && s.blobs[id].ExpiresAt > now {
			out = append(out, id)
		}
	}
	slices.SortFunc(out, func(a, b proto.SyncBlobID) int { return slices.Compare(a[:], b[:]) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
func (s *memoryStore) OutgoingPeers(_ context.Context, id proto.SyncBlobID) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []string{}
	if q := s.outgoing[id]; q != nil {
		for p := range q.peers {
			out = append(out, p)
		}
	}
	return out, nil
}
func (s *memoryStore) MarkOutgoingAttempt(_ context.Context, id proto.SyncBlobID, next uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if q := s.outgoing[id]; q != nil {
		q.next = next
	}
	return nil
}
func (s *memoryStore) ConfirmOutgoing(_ context.Context, id proto.SyncBlobID, peer string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if q := s.outgoing[id]; q != nil {
		q.peers[peer] = true
	}
	return nil
}
func (s *memoryStore) inventory() (int, uint64, map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(uint32(time.Now().Unix()))
	return len(s.blobs), s.bytes, maps.Clone(s.prefixes)
}
