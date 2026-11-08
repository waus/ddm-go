package syncengine

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

var _ proto.Source = (*Worker)(nil)

// ImportedBlobHandler processes an encrypted message before a received blob is stored.
type ImportedBlobHandler func(ctx context.Context, encrypted proto.EncryptedMessage) error

// ConfigRecordsProvider exposes local config records and imports remote records.
type ConfigRecordsProvider interface {
	Records() []proto.ConfigRecord
	AddRecord(ctx context.Context, record proto.ConfigRecord) error
}

// Storage persists sync blobs and peer metadata.
type Storage interface {
	DeliveryStore
	peerStorage
	GetSyncBlobByID(context.Context, proto.SyncBlobID) (*model.SyncBlob, error)
	InsertSyncBlob(context.Context, model.SyncBlob) (bool, error)
	DeleteSyncBlobByID(context.Context, proto.SyncBlobID) error
	DeleteExpiredSyncBlobs(context.Context, uint32) (int, error)
	ListSyncBlobIndexRecords(context.Context) ([]model.SyncBlobIndexRecord, error)
	ListPeers(context.Context) ([]model.Peer, error)
}

// BlobValidator verifies a publication independently of its transport and index.
type BlobValidator func([]byte) (proto.SyncBlobID, proto.EncryptedMessage, error)

// Worker maintains the local sync tree and exchanges blobs with configured sources.
type Worker struct {
	storage Storage
	shards  *ShardPolicy
	configs ConfigRecordsProvider

	sources    *sourcesPool
	servers    []model.Server
	transports []model.Transport
	serversMu  sync.Mutex

	wg             sync.WaitGroup
	pendingDeletes map[proto.SyncBlobID]struct{}
	cancel         context.CancelFunc
	subworkers     []chan syncTask

	pool           *model.BlobsTree
	onImportedBlob ImportedBlobHandler
	validateBlob   BlobValidator
}

// NewWorker starts a sync worker backed by storage.
func NewWorker(
	storage Storage,
	configs ConfigRecordsProvider,
	onImportedBlob ImportedBlobHandler,
	validateBlob BlobValidator,
	shards *ShardPolicy,
) (*Worker, error) {
	if shards == nil {
		panic("shards must not be nil")
	}
	if validateBlob == nil {
		panic("validateBlob must not be nil")
	}
	if onImportedBlob == nil {
		panic("onImportedBlob must not be nil")
	}
	if storage == nil {
		panic("storage must not be nil")
	}
	if configs == nil {
		panic("configs must not be nil")
	}
	w := &Worker{
		storage:        storage,
		shards:         shards,
		configs:        configs,
		sources:        newSourcesPool(storage),
		onImportedBlob: onImportedBlob,
		validateBlob:   validateBlob,
		pendingDeletes: make(map[proto.SyncBlobID]struct{}),
	}

	ctx, cancel := context.WithCancel(context.Background())
	pool, preloadCount, err := w.buildPool(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	w.cancel = cancel
	w.pool = pool
	localState, _ := w.GetSyncState(ctx)
	if err := w.shards.selectCoverage(ctx, w, localState, validateBlob, true); err != nil {
		cancel()
		return nil, err
	}
	w.subworkers = make([]chan syncTask, 0, syncWorkerCount)
	for range syncWorkerCount {
		w.subworkers = append(w.subworkers, w.syncSubworker(ctx))
	}

	w.wg.Go(func() { w.run(ctx, preloadCount, w.subworkers) })
	w.wg.Go(func() { w.runPeerDiscoveryWorker(ctx) })
	w.wg.Go(func() { w.runOutgoing(ctx, storage) })
	return w, nil
}

// AddSource connects a peer source through one of the registered transports.
func (w *Worker) AddSource(ctx context.Context, raw string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fmt.Errorf("sync source upstream must not be empty")
	}

	transport := w.matchTransport(raw)
	if transport == nil {
		return fmt.Errorf("unsupported sync source upstream: %s", raw)
	}
	source, err := transport.CreatePeerSource(ctx, raw)
	if err != nil {
		return err
	}
	return w.addPeerSource(source)
}

func (w *Worker) addPeerSource(source model.Source) error {
	added, err := w.sources.Add(source)
	if err != nil {
		source.Stop()
		return err
	}
	if !added {
		source.Stop()
		return nil
	}
	return nil
}

// Stop shuts down worker goroutines, transport servers, and peer sources.
func (w *Worker) Stop() {
	w.stopServers(context.Background())
	w.cancel()
	w.wg.Wait()
	w.sources.Close()
}

// GetConfigs returns local sync config records for remote peers.
func (w *Worker) GetConfigs(ctx context.Context) ([]proto.ConfigRecord, error) {
	records := w.configs.Records()
	if len(records) == 0 {
		return nil, fmt.Errorf("config table is empty")
	}

	return records, nil
}

// GetSyncBlobs returns retained blobs by id, preserving result positions.
func (w *Worker) GetSyncBlobs(ctx context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	results := make([]*proto.SyncBlob, len(ids))
	for idx, id := range ids {
		blob, err := w.storage.GetSyncBlobByID(ctx, id)
		if err != nil {
			return nil, err
		}
		if blob == nil {
			continue
		}

		results[idx] = &proto.SyncBlob{
			ID:      id,
			Payload: append([]byte(nil), blob.Blob...),
		}
	}
	return results, nil
}

// GetMessageIndexRoot returns the current local message index root.
func (w *Worker) GetMessageIndexRoot(_ context.Context) (*proto.MessageIndexNode, error) {
	pool := w.pool

	root := pool.LatestRoot()
	return &root.Node, nil
}

// GetMessageIndexNode returns a local message index node by hash.
func (w *Worker) GetMessageIndexNode(_ context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	pool := w.pool

	node, ok := pool.Node(id)
	if !ok {
		return nil, nil
	}
	return &node, nil
}

// TotalSyncedMessages returns the number of live blobs in the local sync tree.
func (w *Worker) TotalSyncedMessages() int {
	pool := w.pool
	root := pool.LatestRoot()
	if root.Node.Leaf != nil {
		return 1
	}
	return int(root.Node.Branch.ChildrenCount)
}

// OnlinePeerCountSince counts peers seen online at or after cutoff.
func (w *Worker) OnlinePeerCountSince(cutoff time.Time) int {
	return w.sources.onlineCountSince(cutoff)
}

func (w *Worker) buildPool(ctx context.Context) (*model.BlobsTree, int, error) {
	now, err := nowUnixSeconds()
	if err != nil {
		return nil, 0, err
	}
	if _, err := w.storage.DeleteExpiredSyncBlobs(ctx, now); err != nil {
		return nil, 0, err
	}

	records, err := w.storage.ListSyncBlobIndexRecords(ctx)
	if err != nil {
		return nil, 0, err
	}

	preload := make(chan model.BlobsTreeInitRecord, len(records))
	preloaded := 0
	for _, record := range records {
		if record.ExpiresAt <= now {
			continue
		}
		preload <- model.BlobsTreeInitRecord{
			SyncBlobID: record.BlobID,
			ExpiresAt:  record.ExpiresAt,
		}
		preloaded++
	}
	close(preload)

	return model.NewBlobsTree(preload), preloaded, nil
}

func (w *Worker) run(ctx context.Context, preloadCount int, subworkers []chan syncTask) {
	logger := slog.With("component", "sync_worker")
	logger.Info("worker started", "preloaded_blobs", preloadCount)
	ticker := time.NewTicker(time.Second * 5)
	defer ticker.Stop()
	sourceSaveTicker := time.NewTicker(sourceSaveInterval)
	defer sourceSaveTicker.Stop()
	defer func() {
		w.sources.saveUpdatedPeersLog(context.Background())
		logger.Info("worker stopped")
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.collectGarbage(ctx)
			if err := w.refreshCoverage(ctx); err != nil {
				slog.Warn("reassess shard coverage", "error", err)
			}
			sources := w.sources.getActive(syncWorkerCount)
		ext:
			for _, s := range sources {
				if !s.syncing.CompareAndSwap(false, true) {
					syncSourceDispatchMetric.WithLabelValues(s.ID(), "busy").Inc()
					continue
				}
				for _, sw := range subworkers {
					select {
					case sw <- syncTask{
						prefix: "",
						s:      s,
					}:
						syncSourceDispatchMetric.WithLabelValues(s.ID(), "scheduled").Inc()
						continue ext
					default:

					}
				}
				s.syncing.Store(false)
				syncSourceDispatchMetric.WithLabelValues(s.ID(), "busy").Inc()
			}
			ticker.Reset(time.Second * 5)
		case <-sourceSaveTicker.C:
			w.sources.saveUpdatedPeersLog(ctx)
			sourceSaveTicker.Reset(sourceSaveInterval)
		}
	}
}

// AddBlob inserts an already-stored blob into the local message index.
func (w *Worker) AddBlob(blob model.SyncBlob) error {
	if blob.ExpiresAt <= uint32(time.Now().Unix()) {
		return nil
	}

	pool := w.pool
	_, _, err := pool.Add(blob.BlobID, blob.ExpiresAt)
	return err
}

func (w *Worker) collectGarbage(ctx context.Context) {
	for _, id := range w.pool.CollectGarbage(uint32(time.Now().Unix())) {
		w.pendingDeletes[id] = struct{}{}
	}
	for id := range w.pendingDeletes {
		if err := w.storage.DeleteSyncBlobByID(ctx, id); err != nil {
			slog.Warn("delete unreferenced sync blob", "id", id, "error", err)
		} else {
			delete(w.pendingDeletes, id)
		}
	}
}

type syncTask struct {
	prefix string
	s      *source
}

func (w *Worker) syncSubworker(ctx context.Context) chan syncTask {
	c := make(chan syncTask)
	w.wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-c:
				startedAt := time.Now()
				taskCtx, cancel := context.WithTimeout(ctx, time.Minute*10)
				err := w.sync(taskCtx, t.prefix, t.s)
				t.s.syncing.Store(false)
				cancel()
				result := syncMetricResult(err)
				syncWorkerTaskDurationMetric.WithLabelValues(t.s.ID(), result).Observe(time.Since(startedAt).Seconds())
				if err != nil {
					slog.Info("sync failed", "prefix", t.prefix, "err", err)
				}
			}
		}
	})
	return c
}

func (w *Worker) sync(ctx context.Context, prefix string, s *source) (err error) {
	startedAt := time.Now()
	result := ""
	defer func() {
		if result == "" {
			result = syncMetricResult(err)
		}
		syncSourceOperationDurationMetric.WithLabelValues(s.ID(), "sync", result).Observe(time.Since(startedAt).Seconds())
	}()
	configs, err := s.GetConfigs(ctx)
	if err != nil {
		return err
	}
	for _, record := range configs {
		if err := w.configs.AddRecord(ctx, record); err != nil {
			return err
		}
	}

	if !s.Flags().Has(model.SyncSourceFlagSupportTree) {
		result = "unsupported"
		return nil
	}
	if err := w.refreshCoverage(ctx); err != nil {
		return err
	}
	state, err := proto.ReadSyncState(ctx, s.Source)
	if err != nil {
		return err
	}
	if err = w.shards.selectCoverage(ctx, s, state, w.validateBlob, false); err != nil {
		return err
	}
	normalizedPrefix, err := proto.NormalizeStreamPrefix(prefix)
	if err != nil {
		return err
	}
	pull := proto.IntersectCoverage(w.shards.Coverage(), []proto.StreamPrefix{proto.StreamPrefix(normalizedPrefix)})
	var push []proto.StreamPrefix
	if s.Flags().Has(model.SyncSourceFlagWritable) {
		push = state.Coverage
		if !s.Flags().Has(model.SyncSourceFlagRouted) {
			push = []proto.StreamPrefix{""}
		}
	}
	ranges := proto.NormalizeCoverage(append(slices.Clone(pull), push...))
	local := &source{Source: w, rating: ratingDefault}
	root, err := w.GetMessageIndexRoot(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.reconciled == nil {
		s.reconciled = make(map[proto.StreamPrefix]syncCheckpoint)
	}
	for cached := range s.reconciled {
		if !slices.Contains(ranges, cached) {
			delete(s.reconciled, cached)
		}
	}
	s.mu.Unlock()
	for _, p := range ranges {
		left, err := syncSubtree(ctx, local, root, string(p))
		if err != nil {
			return err
		}
		right, err := syncSubtree(ctx, s, state.Root, string(p))
		if err != nil {
			return err
		}
		checkpoint := syncCheckpoint{
			hasLocal: left != nil, hasRemote: right != nil,
			pull: proto.IntersectCoverage(pull, []proto.StreamPrefix{p}),
			push: proto.IntersectCoverage(push, []proto.StreamPrefix{p}),
		}
		if left != nil {
			checkpoint.local = left.Hash()
		}
		if right != nil {
			checkpoint.remote = right.Hash()
		}
		s.mu.Lock()
		cached, ok := s.reconciled[p]
		s.mu.Unlock()
		if ok && cached.matches(checkpoint) {
			continue
		}
		if err := reconcile(ctx, w.validateBlob, left, right, local, s, checkpoint.pull, checkpoint.push); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		s.reconciled[p] = checkpoint
		s.mu.Unlock()
	}
	return nil
}

// ID returns the local source id.
func (w *Worker) ID() string {
	return "local"
}

// Flags returns the local source capabilities.
func (w *Worker) Flags() model.SyncSourceFlags {
	return model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable
}

// DiscoverPeers is a no-op for the local source.
func (w *Worker) DiscoverPeers(context.Context) ([]string, error) {
	return nil, nil
}

// Push imports a blob received from a remote source.
func (w *Worker) Push(ctx context.Context, blob proto.SyncBlob) error {
	id, encrypted, err := w.validateBlob(blob.Payload)
	if err != nil {
		return err
	}
	if id != blob.ID {
		return fmt.Errorf("sync blob id %s does not match payload %s", blob.ID.Hex(), id.Hex())
	}
	for _, prefix := range w.shards.Coverage() {
		if prefix.Matches(encrypted.StreamNumber) {
			_, err = w.storeValidatedBlob(ctx, blob, encrypted)
			return err
		}
	}
	return fmt.Errorf("%w: stream %s outside maintained coverage", proto.ErrSyncSourceUnavailable, encrypted.StreamNumber.Hex())
}

func (w *Worker) storeValidatedBlob(ctx context.Context, blob proto.SyncBlob, encrypted proto.EncryptedMessage) (bool, error) {
	imported := model.SyncBlob{
		BlobID:    blob.ID,
		Blob:      append([]byte(nil), blob.Payload...),
		Source:    model.SyncBlobSourceImported,
		ExpiresAt: encrypted.ExpiresTime,
	}
	if err := w.onImportedBlob(ctx, encrypted); err != nil {
		return false, fmt.Errorf("process imported sync blob %s callback: %w", imported.BlobID.Hex(), err)
	}

	inserted, err := w.storage.InsertSyncBlob(ctx, imported)
	if !inserted || err != nil {
		return false, err
	}

	return true, w.AddBlob(imported)
}
