package syncengine

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	filesource "github.com/waus/ddm-go/pkg/syncengine/transports/file"
	httpsource "github.com/waus/ddm-go/pkg/syncengine/transports/http"
)

var _ proto.Source = (*Worker)(nil)

// ImportedBlobHandler processes an encrypted message before a received blob is stored.
type ImportedBlobHandler func(ctx context.Context, encrypted proto.EncryptedMessage) error

// ConfigRecordsProvider exposes local config records and imports remote records.
type ConfigRecordsProvider interface {
	Records() []proto.ConfigRecord
	AddRecord(ctx context.Context, record proto.ConfigRecord) error
}

// Worker maintains the local sync tree and exchanges blobs with configured sources.
type Worker struct {
	storage *db.Storage
	configs ConfigRecordsProvider

	sources    *sourcesPool
	servers    []model.Server
	transports []model.Transport
	serversMu  sync.Mutex

	cancel     context.CancelFunc
	subworkers []chan syncTask

	pool           *model.BlobsTree
	onImportedBlob ImportedBlobHandler
	configAtUnix   func(int64) (proto.ConfigRuntime, error)
}

// NewWorker starts a sync worker backed by storage.
func NewWorker(
	storage *db.Storage,
	configs ConfigRecordsProvider,
	onImportedBlob ImportedBlobHandler,
	configAtUnix func(int64) (proto.ConfigRuntime, error),
) (*Worker, error) {
	if configAtUnix == nil {
		panic("configAtUnix must not be nil")
	}
	if onImportedBlob == nil {
		panic("onImportedBlob must not be nil")
	}
	if configs == nil {
		panic("configs must not be nil")
	}
	w := &Worker{
		storage:        storage,
		configs:        configs,
		sources:        newSourcesPool(storage),
		onImportedBlob: onImportedBlob,
		configAtUnix:   configAtUnix,
	}

	ctx, cancel := context.WithCancel(context.Background())
	pool, preloadCount, err := w.buildPool(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	w.cancel = cancel
	w.pool = pool
	w.subworkers = make([]chan syncTask, 0, syncWorkerCount)
	for range syncWorkerCount {
		w.subworkers = append(w.subworkers, w.syncSubworker(ctx))
	}
	for _, transport := range []model.Transport{filesource.Transport{}, httpsource.Transport{}} {
		if err := w.RegisterTransport(ctx, transport); err != nil {
			cancel()
			return nil, err
		}
	}

	go w.run(ctx, pool, preloadCount, w.subworkers)
	go w.runPeerDiscoveryWorker(ctx)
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
	time.Sleep(100 * time.Millisecond)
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

// GetSyncBlobs returns live local blobs by id, preserving result positions.
func (w *Worker) GetSyncBlobs(ctx context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	results := make([]*proto.SyncBlob, len(ids))
	now, err := nowUnixSeconds()
	if err != nil {
		return nil, err
	}
	for idx, id := range ids {
		blob, err := w.storage.GetSyncBlobByID(ctx, id)
		if err != nil {
			return nil, err
		}
		if blob == nil || blob.ExpiresAt <= now {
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
	pool, err := w.requirePool()
	if err != nil {
		return nil, err
	}

	root := pool.LatestRoot()
	return &root.Node, nil
}

// GetMessageIndexNode returns a local message index node by hash.
func (w *Worker) GetMessageIndexNode(_ context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	pool, err := w.requirePool()
	if err != nil {
		return nil, err
	}

	node, ok := pool.Node(id)
	if !ok {
		return nil, nil
	}
	return &node, nil
}

// TotalSyncedMessages returns the number of live blobs in the local sync tree.
func (w *Worker) TotalSyncedMessages() int {
	pool, err := w.requirePool()
	if err != nil {
		return 0
	}
	root := pool.LatestRoot()
	if root.Node.Branch == nil {
		return 0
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

	return model.NewBlobsTree(w.storage, preload), preloaded, nil
}

func (w *Worker) run(ctx context.Context, pool *model.BlobsTree, preloadCount int, subworkers []chan syncTask) {
	logger := slog.With("component", "sync_worker")
	logger.Info("worker started", "preloaded_blobs", preloadCount)
	ticker := time.NewTicker(time.Second * 5)
	defer ticker.Stop()
	sourceSaveTicker := time.NewTicker(sourceSaveInterval)
	defer sourceSaveTicker.Stop()
	defer func() {
		w.sources.saveUpdatedPeersLog(context.Background())
		if pool != nil {
			pool.Close()
		}
		logger.Info("worker stopped")
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sources := w.sources.getActive(syncWorkerCount)
		ext:
			for _, s := range sources {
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

	pool, err := w.requirePool()
	if err != nil {
		return err
	}
	_, _, err = pool.Add(blob.BlobID, blob.ExpiresAt)
	return err
}

func (w *Worker) requirePool() (*model.BlobsTree, error) {
	if w.pool == nil {
		return nil, proto.ErrSyncSourceUnavailable
	}
	return w.pool, nil
}

type syncTask struct {
	prefix string
	s      *source
}

func (w *Worker) syncSubworker(ctx context.Context) chan syncTask {
	c := make(chan syncTask)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-c:
				startedAt := time.Now()
				taskCtx, cancel := context.WithTimeout(ctx, time.Minute*10)
				err := w.sync(taskCtx, t.prefix, t.s)
				cancel()
				result := syncMetricResult(err)
				syncWorkerTaskDurationMetric.WithLabelValues(t.s.ID(), result).Observe(time.Since(startedAt).Seconds())
				if err != nil {
					slog.Info("sync failed", "prefix", t.prefix, "err", err)
				}
			}
		}
	}()
	return c
}

func (w *Worker) sync(ctx context.Context, prefix string, s *source) error {
	startedAt := time.Now()
	result := "unsupported"
	defer func() {
		syncSourceOperationDurationMetric.WithLabelValues(s.ID(), "sync", result).Observe(time.Since(startedAt).Seconds())
	}()
	configs, err := s.GetConfigs(ctx)
	if err != nil {
		result = syncMetricResult(err)
		return err
	}
	for _, record := range configs {
		if err := w.configs.AddRecord(ctx, record); err != nil {
			result = syncMetricResult(err)
			return err
		}
	}

	if !s.Flags().Has(model.SyncSourceFlagSupportTree) {
		return nil
	}
	root, err := s.getMessageIndexRoot(ctx)
	if err != nil {
		result = syncMetricResult(err)
		return err
	}
	normalizedPrefix, err := proto.NormalizeStreamPrefix(prefix)
	if err != nil {
		result = syncMetricResult(err)
		return err
	}
	if root == nil {
		result = "empty"
	} else {
		err = recursiveSync(ctx, w.configAtUnix, normalizedPrefix, root, s, &source{Source: w, rating: ratingDefault})
	}
	if err == nil && s.Flags().Has(model.SyncSourceFlagWritable) {
		localRoot, rootErr := w.GetMessageIndexRoot(ctx)
		if rootErr != nil {
			err = rootErr
		} else if localRoot != nil {
			remaining := reverseSyncPushLimit
			err = recursiveSyncWithLimit(ctx, w.configAtUnix, normalizedPrefix, localRoot, &source{Source: w, rating: ratingDefault}, s, &remaining)
		}
	}
	if err != nil || root != nil || s.Flags().Has(model.SyncSourceFlagWritable) {
		result = syncMetricResult(err)
	}
	return err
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

func recursiveSync(ctx context.Context, configAtUnix func(int64) (proto.ConfigRuntime, error), prefix string, node *proto.MessageIndexNode, from, to *source) error {
	return recursiveSyncWithLimit(ctx, configAtUnix, prefix, node, from, to, nil)
}

func recursiveSyncWithLimit(ctx context.Context, configAtUnix func(int64) (proto.ConfigRuntime, error), prefix string, node *proto.MessageIndexNode, from, to *source, remaining *int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if remaining != nil && *remaining <= 0 {
		return nil
	}
	now, err := nowUnixSeconds()
	if err != nil {
		return err
	}
	existing, err := to.GetMessageIndexNode(ctx, node.Hash())
	if err != nil {
		return err
	}
	if existing != nil {
		syncSourceNodesMetric.WithLabelValues(from.ID(), syncNodeType(node), "cached").Inc()
		return nil
	}

	if node.Leaf != nil {
		if !syncPrefixMatchesLeaf(prefix, node.Leaf.SyncBlobID) {
			syncSourceNodesMetric.WithLabelValues(from.ID(), "leaf", "prefix_mismatch").Inc()
			return nil
		}
		if node.Leaf.TTL <= now {
			syncSourceNodesMetric.WithLabelValues(from.ID(), "leaf", "expired").Inc()
			return nil
		}
		syncSourceNodesMetric.WithLabelValues(from.ID(), "leaf", "candidate").Inc()
		if remaining != nil {
			*remaining = *remaining - 1
		}
		return importLeaf(ctx, configAtUnix, *node.Leaf, from, to)
	}
	//it's a branch because node.Leaf is nil and Validation guarantees that node.Branch is not nil

	if node.Branch.MaxTTL < now { //all children are expired
		syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "expired").Inc()
		return nil
	}
	if node.Branch.ChildrenCount == 0 {
		from.decreaseRatingMul(ratingReceivedSomethingStrange) //empty nodes should be merged
		syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "empty").Inc()
		slog.Warn("sync source returned branch with zero children count", "source", from.ID(), "prefix", node.Branch.Prefix)
		return nil
	}

	if len(node.Branch.Prefix) < len(prefix) {
		if !strings.HasPrefix(prefix, node.Branch.Prefix) {
			from.decreaseRatingMul(ratingReceivedSomethingStrange) //should not happen
			syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "prefix_mismatch").Inc()
			slog.Warn("sync source returned prefix that does not match requested prefix",
				"source", from.ID(),
				"requested_prefix", prefix,
				"returned_prefix", node.Branch.Prefix,
			)
			return nil
		}
		nibbleIndex := hexNibbleToIndex(prefix[len(node.Branch.Prefix)])
		if node.Branch.ChildrenIDs[nibbleIndex] == nil {
			syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "missing_child").Inc()
			return nil
		}
		syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "walk").Inc()
		childNode, err := from.getMessageIndexNode(ctx, *node.Branch.ChildrenIDs[nibbleIndex])
		if err != nil {
			return err
		}
		if childNode == nil {
			syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "missing_node").Inc()
			return fmt.Errorf("sync source %s returned nil message index node %s", from.ID(), node.Branch.ChildrenIDs[nibbleIndex].Hex())
		}
		return recursiveSyncWithLimit(ctx, configAtUnix, prefix, childNode, from, to, remaining)
	}
	if !strings.HasPrefix(node.Branch.Prefix, prefix) {
		from.decreaseRatingMul(ratingReceivedSomethingStrange)
		syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "prefix_mismatch").Inc()
		slog.Warn("sync source returned prefix that does not match requested prefix",
			"source", from.ID(),
			"requested_prefix", prefix,
			"returned_prefix", node.Branch.Prefix,
		)
		return nil
	}
	for _, childID := range node.Branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "walk").Inc()
		childNode, err := from.getMessageIndexNode(ctx, *childID)
		if err != nil {
			return err
		}
		if childNode == nil {
			syncSourceNodesMetric.WithLabelValues(from.ID(), "branch", "missing_node").Inc()
			return fmt.Errorf("sync source %s returned nil message index node %s", from.ID(), childID.Hex())
		}
		if err := recursiveSyncWithLimit(ctx, configAtUnix, prefix, childNode, from, to, remaining); err != nil {
			return err
		}
		if remaining != nil && *remaining <= 0 {
			return nil
		}
	}

	return nil
}

func importLeaf(ctx context.Context, configAtUnix func(int64) (proto.ConfigRuntime, error), leaf proto.MessageIndexLeaf, from, to *source) error {
	startedAt := time.Now()
	result := "error"
	defer func() {
		syncSourceOperationDurationMetric.WithLabelValues(from.ID(), "import_leaf", result).Observe(time.Since(startedAt).Seconds())
	}()
	results, err := from.getSyncBlobs(ctx, []proto.SyncBlobID{leaf.SyncBlobID})
	if err != nil {
		result = syncMetricResult(err)
		return err
	}
	if len(results) != 1 {
		from.decreaseRatingMul(ratingReceivedSomethingStrange)
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "result_count_mismatch").Add(1)
		result = "result_count_mismatch"
		return fmt.Errorf("sync source %s returned %d sync blobs, want 1", from.ID(), len(results))
	}
	blob := results[0]
	if blob == nil {
		from.decreaseRatingMul(ratingReceivedSomethingStrange)
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "missing").Add(1)
		result = "missing"
		return fmt.Errorf("sync source %s returned nil sync blob %s", from.ID(), leaf.SyncBlobID.Hex())
	}
	syncSourceBlobsMetric.WithLabelValues(from.ID(), "received").Add(1)
	if blob.ID != leaf.SyncBlobID {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "id_mismatch").Add(1)
		result = "id_mismatch"
		return fmt.Errorf("sync source %s returned sync blob %s, want %s", from.ID(), blob.ID.Hex(), leaf.SyncBlobID.Hex())
	}
	encryptedPrecheck, err := proto.ParseBlob(blob.Payload)
	if err != nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "invalid").Add(1)
		return fmt.Errorf("parse imported sync blob %s: %w", leaf.SyncBlobID.Hex(), err)
	}
	configTime, err := proto.BlobCreatedAtUnix(encryptedPrecheck)
	if err != nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "invalid").Add(1)
		return fmt.Errorf("resolve imported sync blob config time %s: %w", leaf.SyncBlobID.Hex(), err)
	}
	activeConfig, err := configAtUnix(int64(configTime))
	if err != nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "invalid").Add(1)
		return fmt.Errorf("resolve imported sync blob config %s: %w", leaf.SyncBlobID.Hex(), err)
	}
	blobID, encrypted, err := proto.ParseAndValidateBlobAtUnix(blob.Payload, activeConfig, configTime)
	if err != nil {

		syncSourceBlobsMetric.WithLabelValues(from.ID(), "invalid").Add(1)
		return fmt.Errorf("validate imported sync blob %s: %w", leaf.SyncBlobID.Hex(), err)
	}
	if blobID != leaf.SyncBlobID {
		from.decreaseRatingMul(ratingInvalidBlobReceived)
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "id_mismatch").Add(1)
		result = "id_mismatch"
		return fmt.Errorf("validated sync blob id %s does not match tree leaf %s", blobID.Hex(), leaf.SyncBlobID.Hex())
	}
	if encrypted.ExpiresTime != leaf.TTL {
		from.decreaseRatingMul(ratingInvalidBlobReceived)
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "ttl_mismatch").Add(1)
		result = "ttl_mismatch"
		return fmt.Errorf("sync blob %s ttl mismatch: tree=%d blob=%d", blobID.Hex(), leaf.TTL, encrypted.ExpiresTime)
	}

	err = to.Push(ctx, *blob)
	if err != nil {
		syncSourceBlobsMetric.WithLabelValues(from.ID(), "storage_error").Add(1)
		result = syncMetricResult(err)
		return err
	}
	syncSourceBlobsMetric.WithLabelValues(from.ID(), "imported").Add(1)
	from.increaseRatingConst(ratingGoodBlobReceived)
	result = "imported"
	return nil
}

// Push imports a blob received from a remote source.
func (w *Worker) Push(ctx context.Context, blob proto.SyncBlob) error {
	encrypted := proto.MustParseBlob(blob.Payload)
	imported := model.SyncBlob{
		BlobID:    blob.ID,
		Blob:      append([]byte(nil), blob.Payload...),
		Source:    model.SyncBlobSourceImported,
		ExpiresAt: encrypted.ExpiresTime,
	}
	if err := w.onImportedBlob(ctx, encrypted); err != nil { //onImportedBlob can't be nil because it is checked in constructor
		return fmt.Errorf("process imported sync blob %s callback: %w", imported.BlobID.Hex(), err)
	}

	inserted, err := w.storage.InsertSyncBlob(ctx, imported)
	if !inserted || err != nil {
		return err
	}

	return w.AddBlob(imported)
}

func syncPrefixMatchesLeaf(syncPrefix string, id proto.SyncBlobID) bool {
	if syncPrefix == "" {
		return true
	}
	return strings.HasPrefix(id.Hex(), syncPrefix)
}

func hexNibbleToIndex(value byte) int {
	switch {
	case value >= '0' && value <= '9':
		return int(value - '0')
	case value >= 'a' && value <= 'f':
		return int(value-'a') + 10
	default:
		panic(fmt.Sprintf("invalid nibble %q", value))
	}
}

func syncNodeType(node *proto.MessageIndexNode) string {
	if node == nil {
		return "unknown"
	}
	if node.Leaf != nil {
		return "leaf"
	}
	return "branch"
}
