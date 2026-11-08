package main

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	"github.com/waus/ddm-go/pkg/syncengine"
)

type linkKey struct{ A, B nodeID }

func newLinkKey(a, b nodeID) linkKey {
	if a > b {
		a, b = b, a
	}
	return linkKey{a, b}
}

type link struct {
	active                      sync.RWMutex
	statsMu                     sync.Mutex
	forward                     trafficCounters
	reverse                     trafficCounters
	key                         linkKey
	ctx                         context.Context
	cancel                      context.CancelFunc
	created                     time.Time
	calls, errors, bytes, blobs uint64
	inFlight                    int
	elapsed                     time.Duration
	methods                     map[string]uint64
}

// stop prevents new handlers and drains handlers already running.
func (l *link) stop() {
	l.cancel()
	l.active.Lock()
	l.active.Unlock()
}

type linkSnapshot struct {
	Directions []trafficSnapshot `json:"directions"`
	A          nodeID            `json:"a"`
	B          nodeID            `json:"b"`
	Calls      uint64            `json:"calls"`
	Errors     uint64            `json:"errors"`
	Bytes      uint64            `json:"bytes"`
	Blobs      uint64            `json:"blobs"`
	InFlight   int               `json:"in_flight"`
	MeanRPCMS  float64           `json:"mean_rpc_ms"`
	AgeSeconds float64           `json:"age_seconds"`
	Methods    map[string]uint64 `json:"methods"`
}

func (l *link) snapshot() linkSnapshot {
	l.statsMu.Lock()
	defer l.statsMu.Unlock()
	mean := 0.0
	if complete := l.calls - uint64(l.inFlight); complete > 0 {
		mean = float64(l.elapsed) / float64(time.Millisecond) / float64(complete)
	}
	return linkSnapshot{Directions: []trafficSnapshot{l.forward.snapshot(l.key.A, l.key.B), l.reverse.snapshot(l.key.B, l.key.A)}, A: l.key.A, B: l.key.B, Calls: l.calls, Errors: l.errors, Bytes: l.bytes, Blobs: l.blobs, InFlight: l.inFlight, MeanRPCMS: mean, AgeSeconds: time.Since(l.created).Seconds(), Methods: maps.Clone(l.methods)}
}

type memoryTransport struct {
	manager *manager
	owner   *virtualNode
}

var _ model.Transport = (*memoryTransport)(nil)
var _ model.ShardDiscovery = (*memoryTransport)(nil)

func (*memoryTransport) ProtocolName() string     { return "memory" }
func (*memoryTransport) PeerMatch(id string) bool { return strings.HasPrefix(id, memoryProtocol) }
func (t *memoryTransport) CreatePeerSource(_ context.Context, id string) (model.Source, error) {
	if !t.PeerMatch(id) {
		return nil, fmt.Errorf("invalid memory peer")
	}
	t.manager.mu.Lock()
	defer t.manager.mu.Unlock()
	target := t.manager.nodes[nodeID(strings.TrimPrefix(id, memoryProtocol))]
	if target == nil || t.manager.links[newLinkKey(t.owner.id, target.id)] == nil {
		return nil, proto.ErrSyncSourceUnavailable
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &memorySource{transport: t, target: target, link: t.manager.links[newLinkKey(t.owner.id, target.id)], ctx: ctx, cancel: cancel}, nil
}

// Discovery is restricted to graph neighbors, preserving partitions.
func (t *memoryTransport) FindShardPeers(ctx context.Context, _ proto.StreamID) ([]model.Source, error) {
	t.manager.mu.Lock()
	ids := []string{}
	for key := range t.manager.links {
		if key.A == t.owner.id {
			ids = append(ids, memoryProtocol+string(key.B))
		} else if key.B == t.owner.id {
			ids = append(ids, memoryProtocol+string(key.A))
		}
	}
	t.manager.mu.Unlock()
	out := []model.Source{}
	for _, id := range ids {
		source, err := t.CreatePeerSource(ctx, id)
		if err == nil {
			out = append(out, source)
		}
	}
	return out, nil
}

type memorySource struct {
	link      *link
	transport *memoryTransport
	target    *virtualNode
	ctx       context.Context
	cancel    context.CancelFunc
}

var _ model.Source = (*memorySource)(nil)
var _ proto.StateSource = (*memorySource)(nil)

func (s *memorySource) ID() string { return memoryProtocol + string(s.target.id) }
func (*memorySource) Flags() model.SyncSourceFlags {
	return model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable | model.SyncSourceFlagRouted
}
func (*memorySource) DiscoverPeers(context.Context) ([]string, error) { return nil, nil }
func (s *memorySource) Stop()                                         { s.cancel() }

// Calls execute concurrently; disconnect waits for active handlers on this link.
func (s *memorySource) rpc(ctx context.Context, method string, operation func(*syncengine.Worker) (uint64, uint64, error)) (err error) {
	m := s.transport.manager
	started := time.Now()
	m.mu.Lock()
	l := m.links[newLinkKey(s.transport.owner.id, s.target.id)]
	if l != s.link || m.nodes[s.target.id] != s.target {
		m.mu.Unlock()
		return proto.ErrSyncSourceUnavailable
	}
	latency := m.latency
	m.mu.Unlock()
	l.statsMu.Lock()
	l.calls++
	l.inFlight++
	l.methods[method]++
	l.statsMu.Unlock()
	defer func() {
		l.statsMu.Lock()
		l.inFlight--
		l.elapsed += time.Since(started)
		if err != nil {
			l.errors++
		}
		l.statsMu.Unlock()
	}()
	timer := time.NewTimer(latency)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ctx.Done():
		return proto.ErrSyncSourceUnavailable
	case <-l.ctx.Done():
		return proto.ErrSyncSourceUnavailable
	case <-timer.C:
	}
	l.active.RLock()
	defer l.active.RUnlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.ctx.Err() != nil || l.ctx.Err() != nil {
		return proto.ErrSyncSourceUnavailable
	}
	size, blobs, err := operation(s.target.worker)
	l.statsMu.Lock()
	l.bytes += size
	l.blobs += blobs
	l.statsMu.Unlock()
	return err
}
func (s *memorySource) transfer(ctx context.Context, from, to *virtualNode, blob *proto.SyncBlob, push bool) {
	if blob == nil {
		return
	}
	from.stats.sentBlobs.Add(1)
	to.stats.receivedBlobs.Add(1)
	to.store.mu.Lock()
	_, duplicate := to.store.blobs[blob.ID]
	to.store.mu.Unlock()
	to.arrivalsMu.Lock()
	defer to.arrivalsMu.Unlock()
	_, arrived := to.arrivals[blob.ID]
	traffic := s.link.traffic(from.id)
	if push {
		traffic.pushes.Add(1)
	} else {
		traffic.responses.Add(1)
		switch syncengine.ReadPurpose(ctx) {
		case syncengine.BlobReadSync:
			traffic.syncReads.Add(1)
		case syncengine.BlobReadSample:
			traffic.samples.Add(1)
		case syncengine.BlobReadReplica:
			traffic.probes.Add(1)
		}
	}
	if duplicate || arrived {
		to.stats.duplicates.Add(1)
		if push {
			to.stats.pushDuplicates.Add(1)
			traffic.pushDuplicates.Add(1)
		} else {
			to.stats.repeatedResponses.Add(1)
			traffic.repeatedResponses.Add(1)
		}
	}
	if encrypted, err := proto.ParseBlob(blob.Payload); err == nil {
		to.arrivals[blob.ID] = encrypted.ExpiresTime
	}
}
func (s *memorySource) GetConfigs(ctx context.Context) (out []proto.ConfigRecord, err error) {
	err = s.rpc(ctx, "configs", func(w *syncengine.Worker) (uint64, uint64, error) {
		var e error
		out, e = w.GetConfigs(ctx)
		var size uint64
		for _, r := range out {
			size += uint64(len(r))
		}
		return size, 0, e
	})
	return
}
func (s *memorySource) GetSyncState(ctx context.Context) (out proto.SyncState, err error) {
	err = s.rpc(ctx, "state", func(w *syncengine.Worker) (uint64, uint64, error) {
		var e error
		out, e = w.GetSyncState(ctx)
		size := uint64(0)
		if out.Root != nil {
			size += uint64(len(out.Root.MarshalBinary()))
		}
		for _, p := range out.Coverage {
			size += uint64(len(p))
		}
		return size, 0, e
	})
	return
}
func (s *memorySource) GetMessageIndexRoot(ctx context.Context) (out *proto.MessageIndexNode, err error) {
	err = s.rpc(ctx, "root", func(w *syncengine.Worker) (uint64, uint64, error) {
		var e error
		out, e = w.GetMessageIndexRoot(ctx)
		if out == nil {
			return 0, 0, e
		}
		return uint64(len(out.MarshalBinary())), 0, e
	})
	return
}
func (s *memorySource) GetMessageIndexNode(ctx context.Context, id proto.MessageIndexNodeID) (out *proto.MessageIndexNode, err error) {
	err = s.rpc(ctx, "index", func(w *syncengine.Worker) (uint64, uint64, error) {
		var e error
		out, e = w.GetMessageIndexNode(ctx, id)
		size := uint64(len(id))
		if out != nil {
			size += uint64(len(out.MarshalBinary()))
		}
		return size, 0, e
	})
	return
}
func (s *memorySource) GetSyncBlobs(ctx context.Context, ids []proto.SyncBlobID) (out []*proto.SyncBlob, err error) {
	for _, id := range ids {
		s.transport.owner.store.mu.Lock()
		b, exists := s.transport.owner.store.blobs[id]
		s.transport.owner.store.mu.Unlock()
		if exists && b.ExpiresAt > uint32(time.Now().Unix()) {
			traffic := s.link.traffic(s.target.id)
			traffic.knownRequests.Add(1)
			switch syncengine.ReadPurpose(ctx) {
			case syncengine.BlobReadSync:
				traffic.knownSync.Add(1)
			case syncengine.BlobReadSample:
				traffic.knownSamples.Add(1)
			case syncengine.BlobReadReplica:
				traffic.knownProbes.Add(1)
			}
		}
	}
	err = s.rpc(ctx, "blobs", func(w *syncengine.Worker) (uint64, uint64, error) {
		var e error
		out, e = w.GetSyncBlobs(ctx, ids)
		size, count := uint64(len(ids)*proto.SyncBlobIDSize), uint64(0)
		if e == nil {
			for _, blob := range out {
				if blob != nil {
					s.transfer(ctx, s.target, s.transport.owner, blob, false)
					size += uint64(len(blob.Payload) + proto.SyncBlobIDSize)
					count++
				}
			}
		}
		return size, count, e
	})
	return
}
func (s *memorySource) Push(ctx context.Context, blob proto.SyncBlob) error {
	return s.rpc(ctx, "push", func(w *syncengine.Worker) (uint64, uint64, error) {
		s.transfer(ctx, s.transport.owner, s.target, &blob, true)
		return uint64(len(blob.Payload) + proto.SyncBlobIDSize), 1, w.Push(ctx, blob)
	})
}

type trafficCounters struct {
	knownSync, knownSamples, knownProbes                 atomic.Uint64
	pushes, responses, pushDuplicates, repeatedResponses atomic.Uint64
	knownRequests, syncReads, samples, probes            atomic.Uint64
}
type trafficSnapshot struct {
	KnownSync         uint64 `json:"known_sync_requests"`
	KnownSamples      uint64 `json:"known_sample_requests"`
	KnownProbes       uint64 `json:"known_probe_requests"`
	From              nodeID `json:"from"`
	To                nodeID `json:"to"`
	Pushes            uint64 `json:"pushes"`
	Responses         uint64 `json:"responses"`
	PushDuplicates    uint64 `json:"push_duplicates"`
	RepeatedResponses uint64 `json:"repeated_responses"`
	KnownRequests     uint64 `json:"known_requests"`
	SyncReads         uint64 `json:"sync_reads"`
	Samples           uint64 `json:"samples"`
	Probes            uint64 `json:"probes"`
}

func (c *trafficCounters) snapshot(from, to nodeID) trafficSnapshot {
	return trafficSnapshot{c.knownSync.Load(), c.knownSamples.Load(), c.knownProbes.Load(), from, to, c.pushes.Load(), c.responses.Load(), c.pushDuplicates.Load(), c.repeatedResponses.Load(), c.knownRequests.Load(), c.syncReads.Load(), c.samples.Load(), c.probes.Load()}
}
func (l *link) traffic(from nodeID) *trafficCounters {
	if from == l.key.A {
		return &l.forward
	}
	return &l.reverse
}
