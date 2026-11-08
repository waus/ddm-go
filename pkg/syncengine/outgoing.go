package syncengine

import (
	"context"
	"encoding/binary"
	"log/slog"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

type DeliveryStore interface {
	PendingOutgoing(context.Context, uint32, int, int) ([]proto.SyncBlobID, error)
	OutgoingPeers(context.Context, proto.SyncBlobID) ([]string, error)
	MarkOutgoingAttempt(context.Context, proto.SyncBlobID, uint32) error
	ConfirmOutgoing(context.Context, proto.SyncBlobID, string) error
}

func (w *Worker) runOutgoing(ctx context.Context, queue DeliveryStore) {
	ticker := time.NewTicker(OutgoingRetryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.deliverOutgoing(ctx, queue); err != nil {
				slog.Warn("outgoing shard delivery", "error", err)
			}
		}
	}
}
func (w *Worker) deliverOutgoing(ctx context.Context, queue DeliveryStore) error {
	now := uint32(time.Now().Unix())
	ids, err := queue.PendingOutgoing(ctx, now, OutgoingBatchSize, OutgoingReplicaTarget)
	if err != nil {
		return err
	}
	w.serversMu.Lock()
	transports := append([]model.Transport(nil), w.transports...)
	w.serversMu.Unlock()
	for _, id := range ids {
		if err = queue.MarkOutgoingAttempt(ctx, id, now+uint32(OutgoingRetryInterval/time.Second)); err != nil {
			return err
		}
		receipts, err := queue.OutgoingPeers(ctx, id)
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, key := range receipts {
			seen[key] = true
		}
		blob, err := w.storage.GetSyncBlobByID(ctx, id)
		if err != nil {
			return err
		}
		if blob == nil {
			continue
		}
		stream := proto.StreamID(binary.BigEndian.Uint32(id[:4]))
		for _, transport := range transports {
			discovery, ok := transport.(model.ShardDiscovery)
			if !ok {
				continue
			}
			peers, discoverErr := discovery.FindShardPeers(ctx, stream)
			for _, peer := range peers {
				key := peerExchangeSourceKey(peer)
				if len(seen) < OutgoingReplicaTarget && !seen[key] {
					if err := deliverToShard(ctx, peer, stream, proto.SyncBlob{ID: id, Payload: blob.Blob}); err == nil {
						if err = queue.ConfirmOutgoing(ctx, id, key); err != nil {
							peer.Stop()
							for _, p := range peers {
								p.Stop()
							}
							return err
						}
						seen[key] = true
					}
				}
				peer.Stop()
			}
			if discoverErr != nil {
				slog.Debug("find shard peers", "error", discoverErr)
			}
			if len(seen) >= OutgoingReplicaTarget {
				break
			}
		}
	}
	return nil
}
func deliverToShard(ctx context.Context, peer model.Source, stream proto.StreamID, blob proto.SyncBlob) error {
	state, err := proto.ReadSyncState(ctx, peer)
	if err != nil {
		return err
	}
	covered := false
	for _, p := range state.Coverage {
		if p.Matches(stream) {
			covered = true
			break
		}
	}
	if !covered {
		return proto.ErrSyncSourceUnavailable
	}
	ctx = context.WithValue(ctx, blobPurposeKey{}, BlobReadReplica)
	blobs, err := peer.GetSyncBlobs(ctx, []proto.SyncBlobID{blob.ID})
	if err != nil {
		return err
	}
	if len(blobs) != 1 {
		return proto.ErrSyncSourceInvalidResponse
	}
	if blobs[0] != nil {
		if blobs[0].ID != blob.ID || proto.DeriveSyncBlobID(stream, blobs[0].Payload) != blob.ID {
			return proto.ErrSyncSourceInvalidResponse
		}
		return nil
	}
	return peer.Push(ctx, blob)
}
