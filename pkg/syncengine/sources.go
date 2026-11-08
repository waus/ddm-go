package syncengine

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

type source struct {
	syncing atomic.Bool
	model.Source
	id           string
	mu           sync.Mutex
	createdAt    time.Time
	lastOnlineAt time.Time
	lastSavedAt  time.Time
	rating       float64
	reconciled   map[proto.StreamPrefix]syncCheckpoint
}

type peerStorage interface {
	UpsertPeers(ctx context.Context, peers []model.Peer) error
	DeletePeersLastOnlineBefore(ctx context.Context, cutoff time.Time) (int, error)
}

type sourcesPool struct {
	sources     map[string]*source
	peerStorage peerStorage
	mutex       sync.Mutex
}

func newSourcesPool(storage peerStorage) *sourcesPool {
	return &sourcesPool{
		sources:     make(map[string]*source),
		peerStorage: storage,
	}
}

func (p *sourcesPool) Add(s model.Source) (bool, error) {
	return p.add(s, nil)
}

func (p *sourcesPool) AddStored(s model.Source, peer model.Peer) (bool, error) {
	return p.add(s, &peer)
}

func (p *sourcesPool) add(s model.Source, stored *model.Peer) (bool, error) {
	id := s.ID()
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if _, ok := p.sources[id]; ok {
		return false, nil
	}
	now := time.Now().UTC()
	wrapped := &source{
		Source:    s,
		id:        id,
		createdAt: now,
		rating:    ratingDefault,
	}
	if stored != nil {
		wrapped.createdAt = stored.CreatedAt
		wrapped.lastOnlineAt = stored.LastOnlineAt
		wrapped.lastSavedAt = stored.LastOnlineAt
		wrapped.rating = stored.Rating
	}
	p.sources[id] = wrapped
	syncSourceRatingMetric.WithLabelValues(id).Set(wrapped.rating)
	syncSourceCountMetric.Set(float64(len(p.sources)))
	slog.Debug(
		"sync source pool added source",
		"source_id", id,
		"flags", s.Flags(),
		"rating", wrapped.rating,
		"source_count", len(p.sources),
	)
	return true, nil
}

func (p *sourcesPool) getActive(count int) []*source {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	now := time.Now().UTC()
	staleBefore := now.Add(-sourceRetention)
	offlineStartupBefore := now.Add(-sourceOfflineStartup)
	sources := make([]*source, 0, len(p.sources))
	for id, s := range p.sources {
		if s.shouldDrop(staleBefore, offlineStartupBefore) {
			delete(p.sources, id)
			s.Stop()
			slog.Debug("sync source pool removed stale source", "source_id", id)
			continue
		}
		sources = append(sources, s)
	}
	syncSourceCountMetric.Set(float64(len(p.sources)))
	return selectActiveSources(sources, now, count)
}

func (p *sourcesPool) saveUpdatedPeers(ctx context.Context) error {
	if p.peerStorage == nil {
		return nil
	}
	now := time.Now().UTC()
	p.mutex.Lock()
	records := make([]model.Peer, 0, len(p.sources))
	for _, s := range p.sources {
		record, ok := s.peerRecordForSave()
		if ok {
			records = append(records, record)
		}
	}
	p.mutex.Unlock()

	if err := p.peerStorage.UpsertPeers(ctx, records); err != nil {
		return err
	}
	if _, err := p.peerStorage.DeletePeersLastOnlineBefore(ctx, now.Add(-sourceRetention)); err != nil {
		return err
	}

	p.mutex.Lock()
	defer p.mutex.Unlock()
	for _, record := range records {
		if s := p.sources[record.ID]; s != nil {
			s.markSaved(record.LastOnlineAt)
		}
	}
	return nil
}

func (p *sourcesPool) peerExchangeSources() []model.Source {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	seen := make(map[string]struct{}, len(p.sources))
	out := make([]model.Source, 0, len(p.sources))
	for _, s := range p.sources {
		if s.Flags().Has(model.SyncSourceFlagSupportPeerExchange) {
			key := peerExchangeSourceKey(s.Source)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, s.Source)
		}
	}
	return out
}

func peerExchangeSourceKey(source model.Source) string {
	if identity, ok := source.(interface{ PeerExchangeKey() string }); ok {
		return identity.PeerExchangeKey()
	}
	return "source:" + source.ID()
}

func (p *sourcesPool) onlineCountSince(cutoff time.Time) int {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	count := 0
	for _, s := range p.sources {
		if s.onlineSince(cutoff) {
			count++
		}
	}
	return count
}

func (p *sourcesPool) Close() {
	p.mutex.Lock()
	for _, item := range p.sources {
		item.Stop()
	}
	p.mutex.Unlock()
}

func (s *source) ID() string {
	if s.id != "" {
		return s.id
	}
	if s.Source == nil {
		return ""
	}
	return s.Source.ID()
}

func (s *source) decreaseRatingMul(coefficient float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rating /= coefficient
	if math.IsNaN(s.rating) {
		s.rating = 0
	}
	syncSourceRatingMetric.WithLabelValues(s.ID()).Set(s.rating)
}

func (s *source) increaseRatingConst(coefficient float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rating += coefficient
	if math.IsNaN(s.rating) {
		s.rating = ratingDefault
	}
	syncSourceRatingMetric.WithLabelValues(s.ID()).Set(s.rating)
}

func (s *source) getMessageIndexRoot(ctx context.Context) (*proto.MessageIndexNode, error) {
	startedAt := time.Now()
	root, err := s.GetMessageIndexRoot(ctx)
	if err == nil {
		s.markOnline(time.Now().UTC())
	} else {
		s.penalizeIfSourceFault(err)
	}
	result := syncMetricResult(err)
	if err == nil && root == nil {
		result = "empty"
	}
	syncSourceOperationDurationMetric.WithLabelValues(s.ID(), "get_root", result).Observe(time.Since(startedAt).Seconds())
	return root, err
}

func (s *source) getMessageIndexNode(ctx context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	startedAt := time.Now()
	node, err := s.GetMessageIndexNode(ctx, id)
	if err != nil {
		s.penalizeIfSourceFault(err)
	}
	result := syncMetricResult(err)
	if err == nil && node == nil {
		result = "missing"
	}
	syncSourceOperationDurationMetric.WithLabelValues(s.ID(), "get_node", result).Observe(time.Since(startedAt).Seconds())
	return node, err
}

func (s *source) getSyncBlobs(ctx context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	startedAt := time.Now()
	blobs, err := s.GetSyncBlobs(ctx, ids)
	if err != nil {
		s.penalizeIfSourceFault(err)
	}
	syncSourceOperationDurationMetric.WithLabelValues(s.ID(), "get_sync_blobs", syncMetricResult(err)).Observe(time.Since(startedAt).Seconds())
	return blobs, err
}

func (s *source) penalizeIfSourceFault(err error) {
	if err == nil {
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	if errors.Is(err, proto.ErrSyncSourceUnavailable) {
		return
	}
	s.decreaseRatingMul(ratingReceivedSomethingStrange)
}

func (s *source) snapshot() sourceSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return sourceSnapshot{
		source:       s,
		rating:       s.rating,
		lastOnlineAt: s.lastOnlineAt,
	}
}

func (s *source) shouldDrop(staleBefore time.Time, offlineStartupBefore time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastOnlineAt.IsZero() {
		return s.createdAt.Before(offlineStartupBefore)
	}
	return s.lastOnlineAt.Before(staleBefore)
}

func (s *source) onlineSince(cutoff time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.lastOnlineAt.IsZero() && !s.lastOnlineAt.Before(cutoff)
}

func (s *source) peerRecordForSave() (model.Peer, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastOnlineAt.IsZero() || !s.lastOnlineAt.After(s.lastSavedAt) {
		return model.Peer{}, false
	}
	return model.Peer{
		ID:           s.ID(),
		CreatedAt:    s.createdAt,
		LastOnlineAt: s.lastOnlineAt,
		Rating:       s.rating,
	}, true
}

func (s *source) markSaved(lastOnlineAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !lastOnlineAt.IsZero() && !s.lastOnlineAt.After(lastOnlineAt) {
		s.lastSavedAt = lastOnlineAt
	}
}

func (s *source) markOnline(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.After(s.lastOnlineAt) {
		s.lastOnlineAt = now
	}
}

func (p *sourcesPool) saveUpdatedPeersLog(ctx context.Context) {
	if err := p.saveUpdatedPeers(ctx); err != nil {
		slog.Warn("save sync source peers failed", "error", err)
	}
}
