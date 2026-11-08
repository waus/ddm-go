package syncengine

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"strings"
	"sync"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

// ShardPolicy chooses maintained ranges around the node's receiver streams.
type ShardPolicy struct {
	targetLeaves     uint32
	streams          func(context.Context) ([]proto.StreamID, error)
	mu               sync.Mutex
	sequence         uint64
	selections       map[proto.StreamID]proto.StreamPrefix
	anchor           proto.StreamID
	now              func() time.Time
	lastReassessment time.Time
	observations     map[string]shardObservation
}

type shardObservation struct {
	at         time.Time
	sequence   uint64
	selections map[proto.StreamID]proto.StreamPrefix
}

func NewShardPolicy(target uint32, streams func(context.Context) ([]proto.StreamID, error)) *ShardPolicy {
	if target == 0 {
		panic("target leaf count must be positive")
	}
	var seed [4]byte
	if _, err := rand.Read(seed[:]); err != nil {
		panic(err)
	}
	anchor := proto.StreamID(binary.BigEndian.Uint32(seed[:]))
	return &ShardPolicy{
		targetLeaves: target,
		streams:      streams,
		anchor:       anchor,
		now:          time.Now,
		observations: make(map[string]shardObservation),
		selections:   map[proto.StreamID]proto.StreamPrefix{anchor: proto.StreamPrefix(anchor.Hex()[:MinSplit])},
	}
}
func (p *ShardPolicy) Coverage() []proto.StreamPrefix {
	p.mu.Lock()
	defer p.mu.Unlock()
	ranges := make([]proto.StreamPrefix, 0, len(p.selections))
	for _, prefix := range p.selections {
		ranges = append(ranges, prefix)
	}
	return proto.NormalizeCoverage(ranges)
}
func (p *ShardPolicy) selectCoverage(ctx context.Context, s model.Source, state proto.SyncState, validate BlobValidator, local bool) error {
	p.mu.Lock()
	p.sequence++
	sequence := p.sequence
	observedAt := p.now()
	p.mu.Unlock()
	streams, err := p.receiverStreams(ctx)
	if err != nil {
		return err
	}
	next := make(map[proto.StreamID]proto.StreamPrefix, len(streams))
	for _, stream := range streams {
		key := stream.Hex()
		depth := MinSplit
		node := state.Root
		for node != nil && node.Branch != nil && sourceCheckSubtreeSize(node) > p.targetLeaves && depth < MaxSplit {
			branch := node.Branch
			common := 0
			for common < len(branch.Prefix) && common < MaxSplit && key[common] == branch.Prefix[common] {
				common++
			}
			depth = max(depth, min(common+1, MaxSplit))
			if common < len(branch.Prefix) || depth == MaxSplit {
				break
			}
			children, err := checkSourceLoadChildren(ctx, s, *branch)
			if err != nil {
				return err
			}
			node = children[strings.IndexByte("0123456789abcdef", key[common])]
		}
		next[stream] = proto.StreamPrefix(key[:depth])
	}
	sampled := local
	for {
		// Account membership may change during tree traversal or sampling.
		streams, err = p.receiverStreams(ctx)
		if err != nil {
			return err
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		p.mu.Lock()
		narrows := false
		for _, stream := range streams {
			if len(next[stream]) > max(MinSplit, len(p.selections[stream])) {
				narrows = true
				break
			}
		}
		if sampled || !narrows {
			break
		}
		p.mu.Unlock()
		if err := checkSnapshot(ctx, validate, s, state.Root); err != nil {
			return err
		}
		sampled = true
	}
	defer p.mu.Unlock()
	previous := p.selections
	now := p.now()
	if now.Sub(observedAt) >= ShardReassessmentInterval {
		return nil
	}
	for id, observation := range p.observations {
		if now.Sub(observation.at) >= ShardReassessmentInterval {
			delete(p.observations, id)
		}
	}
	key := "remote:" + s.ID()
	if local {
		key = "local"
	}
	if latest, ok := p.observations[key]; ok && latest.sequence > sequence {
		return nil
	}
	p.observations[key] = shardObservation{at: observedAt, sequence: sequence, selections: next}
	expand := local && (p.lastReassessment.IsZero() || now.Sub(p.lastReassessment) >= ShardReassessmentInterval)
	if expand {
		p.lastReassessment = now
	}
	combined := make(map[proto.StreamID]proto.StreamPrefix, len(streams))
	for _, stream := range streams {
		prefix := proto.StreamPrefix(stream.Hex()[:MinSplit])
		if !expand {
			if old, ok := previous[stream]; ok {
				prefix = old
			}
		}
		// The deepest per-snapshot choice equals thresholding the maximum count at each depth.
		for _, observation := range p.observations {
			if candidate, ok := observation.selections[stream]; ok && len(candidate) > len(prefix) {
				prefix = candidate
			}
		}
		combined[stream] = prefix
	}
	p.selections = combined
	return nil
}
func (p *ShardPolicy) receiverStreams(ctx context.Context) ([]proto.StreamID, error) {
	streams := []proto.StreamID{p.anchor}
	if p.streams != nil {
		own, err := p.streams(ctx)
		if err != nil {
			return nil, err
		}
		if len(own) > 0 {
			streams = own
		}
	}
	unique := make(map[proto.StreamID]bool, len(streams))
	out := make([]proto.StreamID, 0, len(streams))
	for _, stream := range streams {
		if !unique[stream] {
			unique[stream] = true
			out = append(out, stream)
		}
	}
	return out, nil
}

func (w *Worker) GetSyncState(ctx context.Context) (proto.SyncState, error) {
	root, err := w.GetMessageIndexRoot(ctx)
	return proto.SyncState{Root: root, Coverage: w.shards.Coverage()}, err
}

func (w *Worker) refreshCoverage(ctx context.Context) error {
	state, err := w.GetSyncState(ctx)
	if err != nil {
		return err
	}
	return w.shards.selectCoverage(ctx, w, state, w.validateBlob, true)
}
