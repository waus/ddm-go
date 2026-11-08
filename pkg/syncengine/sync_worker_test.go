package syncengine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type recursiveSyncTestSource struct {
	id          string
	flags       model.SyncSourceFlags
	nilRoot     bool
	root        proto.MessageIndexNode
	nodes       map[proto.MessageIndexNodeID]proto.MessageIndexNode
	blobs       map[proto.SyncBlobID]model.SyncBlob
	configs     []proto.ConfigRecord
	configErr   error
	rootErr     error
	nodeErr     error
	blobErr     error
	rootLookups int
	nodeLookups []proto.MessageIndexNodeID
	blobLookups []proto.SyncBlobID
	pushed      []proto.SyncBlobID
}

func (s *recursiveSyncTestSource) ID() string {
	return s.id
}

func (s *recursiveSyncTestSource) Flags() model.SyncSourceFlags {
	if s.flags != model.SyncSourceFlagNone {
		return s.flags
	}
	return model.SyncSourceFlagSupportTree
}

func (s *recursiveSyncTestSource) DiscoverPeers(context.Context) ([]string, error) {
	return nil, nil
}

func (s *recursiveSyncTestSource) GetConfigs(context.Context) ([]proto.ConfigRecord, error) {
	if s.configErr != nil {
		return nil, s.configErr
	}
	out := make([]proto.ConfigRecord, 0, len(s.configs))
	for _, config := range s.configs {
		out = append(out, config.Clone())
	}
	return out, nil
}

func (s *recursiveSyncTestSource) GetSyncBlobs(_ context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	s.blobLookups = append(s.blobLookups, ids...)
	if s.blobErr != nil {
		return nil, s.blobErr
	}
	out := make([]*proto.SyncBlob, len(ids))
	for idx, id := range ids {
		blob, ok := s.blobs[id]
		if !ok {
			continue
		}
		out[idx] = &proto.SyncBlob{
			ID:      id,
			Payload: append([]byte(nil), blob.Blob...),
		}
	}
	return out, nil
}

func (s *recursiveSyncTestSource) Stop() {

}

func (s *recursiveSyncTestSource) GetMessageIndexRoot(context.Context) (*proto.MessageIndexNode, error) {
	s.rootLookups++
	if s.rootErr != nil {
		return nil, s.rootErr
	}
	if s.nilRoot {
		return nil, nil
	}
	root := s.root
	return &root, nil
}

func (s *recursiveSyncTestSource) GetMessageIndexNode(_ context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	s.nodeLookups = append(s.nodeLookups, id)
	if s.nodeErr != nil {
		return nil, s.nodeErr
	}
	node, ok := s.nodes[id]
	if !ok {
		return nil, nil
	}
	copy := node
	return &copy, nil
}

func (s *recursiveSyncTestSource) Push(ctx context.Context, blob proto.SyncBlob) error {
	s.pushed = append(s.pushed, blob.ID)
	return nil
}

type syncWorkerTestConfigs struct{}

func (syncWorkerTestConfigs) Records() []proto.ConfigRecord {
	return nil
}

func (syncWorkerTestConfigs) AddRecord(context.Context, proto.ConfigRecord) error {
	return nil
}

func TestRecursiveSyncImportsMissingLeavesAndSkipsKnownSubtrees(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	existingBlob := makeTestSyncBlob(t, 0x11020304, uint32(time.Now().Add(30*time.Minute).Unix()))
	missingBlob := makeTestSyncBlob(t, 0xa10b0c0d, uint32(time.Now().Add(30*time.Minute).Unix()))

	inserted, err := app.storage.InsertSyncBlob(ctx, existingBlob)
	if err != nil {
		t.Fatalf("insert existing sync blob: %v", err)
	}
	if !inserted {
		t.Fatal("expected existing sync blob insert")
	}
	if err := app.Worker.AddBlob(existingBlob); err != nil {
		t.Fatalf("add existing sync blob to worker: %v", err)
	}

	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{existingBlob, missingBlob})
	testSource := &recursiveSyncTestSource{
		id:    t.Name(),
		root:  root,
		nodes: nodes,
		blobs: map[proto.SyncBlobID]model.SyncBlob{
			existingBlob.BlobID: existingBlob,
			missingBlob.BlobID:  missingBlob,
		},
	}
	importedBefore := metricValue(t, syncSourceBlobsMetric.WithLabelValues(testSource.id, "imported"))
	receivedBefore := metricValue(t, syncSourceBlobsMetric.WithLabelValues(testSource.id, "received"))
	ratingBefore := metricValue(t, syncSourceRatingMetric.WithLabelValues(testSource.id))
	validateBlob := app.Worker.validateBlob
	if err := importSnapshot(ctx, validateBlob, "", &root, &source{Source: testSource}, &source{Source: app.Worker}); err != nil {
		t.Fatalf("recursive sync: %v", err)
	}

	if len(testSource.blobLookups) != 1 || testSource.blobLookups[0] != missingBlob.BlobID {
		t.Fatalf("blob lookups = %v, want only %s", testSource.blobLookups, missingBlob.BlobID.Hex())
	}

	storedMissing, err := app.storage.GetSyncBlobByID(ctx, missingBlob.BlobID)
	if err != nil {
		t.Fatalf("get imported sync blob: %v", err)
	}
	if storedMissing == nil {
		t.Fatal("expected imported sync blob in storage")
	}
	if storedMissing.Source != model.SyncBlobSourceImported {
		t.Fatalf("imported sync blob source = %q, want %q", storedMissing.Source, model.SyncBlobSourceImported)
	}

	localRoot, err := app.Worker.GetMessageIndexRoot(ctx)
	if err != nil {
		t.Fatalf("get local root after recursive sync: %v", err)
	}
	if localRoot == nil {
		t.Fatal("expected local root after recursive sync")
	}
	if localRoot.Hash() != root.Hash() {
		t.Fatalf("local root hash = %s, want %s", localRoot.Hash().Hex(), root.Hash().Hex())
	}
	if got := metricValue(t, syncSourceBlobsMetric.WithLabelValues(testSource.id, "received")); got != receivedBefore+1 {
		t.Fatalf("received blobs metric = %v, want %v", got, receivedBefore+1)
	}
	if got := metricValue(t, syncSourceBlobsMetric.WithLabelValues(testSource.id, "imported")); got != importedBefore+1 {
		t.Fatalf("imported blobs metric = %v, want %v", got, importedBefore+1)
	}
	if got := metricValue(t, syncSourceRatingMetric.WithLabelValues(testSource.id)); got <= ratingBefore {
		t.Fatalf("source rating metric = %v, want > %v", got, ratingBefore)
	}
}

func TestImportLeafDoesNotPenalizeUnavailableSource(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	blob := makeTestSyncBlob(t, 0x71020304, uint32(time.Now().Add(30*time.Minute).Unix()))
	remote := &source{
		Source: &recursiveSyncTestSource{
			id:      t.Name(),
			blobErr: proto.ErrSyncSourceUnavailable,
		},
		rating: ratingDefault,
	}

	err := importLeaf(
		ctx,
		app.Worker.validateBlob,
		proto.MessageIndexLeaf{
			SyncBlobID: blob.BlobID,
			TTL:        blob.ExpiresAt,
		},
		remote,
		&source{Source: app.Worker, rating: ratingDefault},
	)
	if !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		t.Fatalf("import leaf error = %v, want ErrSyncSourceUnavailable", err)
	}
	if got := remote.snapshot().rating; got != ratingDefault {
		t.Fatalf("rating = %v, want %v", got, ratingDefault)
	}
}

func TestRecursiveSyncRespectsStreamPrefix(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	wantedBlob := makeTestSyncBlob(t, 0x11020304, uint32(time.Now().Add(30*time.Minute).Unix()))
	unwantedBlob := makeTestSyncBlob(t, 0xa10b0c0d, uint32(time.Now().Add(30*time.Minute).Unix()))

	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{wantedBlob, unwantedBlob})
	testSource := &recursiveSyncTestSource{
		id:    t.Name(),
		root:  root,
		nodes: nodes,
		blobs: map[proto.SyncBlobID]model.SyncBlob{
			wantedBlob.BlobID:   wantedBlob,
			unwantedBlob.BlobID: unwantedBlob,
		},
	}
	validateBlob := app.Worker.validateBlob
	if err := importSnapshot(ctx, validateBlob, wantedBlob.BlobID.Hex()[:8], &root, &source{Source: testSource}, &source{Source: app.Worker}); err != nil {
		t.Fatalf("recursive sync with prefix: %v", err)
	}

	if len(testSource.blobLookups) != 1 || testSource.blobLookups[0] != wantedBlob.BlobID {
		t.Fatalf("blob lookups = %v, want only %s", testSource.blobLookups, wantedBlob.BlobID.Hex())
	}
	if len(testSource.nodeLookups) != 2 {
		t.Fatalf("node lookups len = %d, want 2 direct children for metadata validation", len(testSource.nodeLookups))
	}

	storedWanted, err := app.storage.GetSyncBlobByID(ctx, wantedBlob.BlobID)
	if err != nil {
		t.Fatalf("get wanted sync blob: %v", err)
	}
	if storedWanted == nil {
		t.Fatal("expected wanted sync blob in storage")
	}

	storedUnwanted, err := app.storage.GetSyncBlobByID(ctx, unwantedBlob.BlobID)
	if err != nil {
		t.Fatalf("get unwanted sync blob: %v", err)
	}
	if storedUnwanted != nil {
		t.Fatal("did not expect unrelated sync blob in storage")
	}
}

func TestImportLeafDoesNotStoreBlobWhenCallbackFails(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	blob := makeTestSyncBlob(t, 0x1a2b3c4d, uint32(time.Now().Add(30*time.Minute).Unix()))
	sourceID := t.Name()
	testSource := &recursiveSyncTestSource{
		id: sourceID,
		blobs: map[proto.SyncBlobID]model.SyncBlob{
			blob.BlobID: blob,
		},
	}

	expectedErr := errors.New("callback failed")
	app.Worker.onImportedBlob = func(context.Context, proto.EncryptedMessage) error {
		return expectedErr
	}
	validateBlob := app.Worker.validateBlob
	leaf := proto.MessageIndexLeaf{
		SyncBlobID: blob.BlobID,
		TTL:        blob.ExpiresAt,
	}
	err := importLeaf(ctx, validateBlob, leaf, &source{Source: testSource, rating: 1}, &source{Source: app.Worker})
	if err == nil {
		t.Fatal("expected callback error")
	}
	if !errors.Is(err, expectedErr) {
		t.Fatalf("import leaf error = %v, want %v", err, expectedErr)
	}

	stored, err := app.storage.GetSyncBlobByID(ctx, blob.BlobID)
	if err != nil {
		t.Fatalf("get rolled back blob: %v", err)
	}
	if stored != nil {
		t.Fatalf("expected rolled back blob to be deleted, got %+v", stored)
	}
}

func TestPushProcessesExistingBlobBeforeDuplicateInsert(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	storage, err := db.OpenStorage(filepath.Join(t.TempDir(), db.FileName))
	if err != nil {
		t.Fatalf("open test storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	blob := makeTestSyncBlob(t, 0x1a2b3c4d, uint32(time.Now().Add(30*time.Minute).Unix()))
	inserted, err := storage.InsertSyncBlob(ctx, blob)
	if err != nil {
		t.Fatalf("insert existing sync blob: %v", err)
	}
	if !inserted {
		t.Fatal("expected existing sync blob insert")
	}

	processed := 0
	worker, err := NewWorker(
		storage,
		syncWorkerTestConfigs{},
		func(context.Context, proto.EncryptedMessage) error {
			processed++
			return nil
		},
		func(payload []byte) (proto.SyncBlobID, proto.EncryptedMessage, error) {
			encrypted, err := proto.ParseBlob(payload)
			return proto.DeriveSyncBlobID(encrypted.StreamNumber, payload), encrypted, err
		},
		NewShardPolicy(TargetShardLeaves, nil),
	)
	if err != nil {
		t.Fatalf("new sync worker: %v", err)
	}
	defer worker.Stop()

	if err := worker.Push(ctx, proto.SyncBlob{ID: blob.BlobID, Payload: blob.Blob}); err != nil {
		t.Fatalf("push existing sync blob: %v", err)
	}
	if processed != 1 {
		t.Fatalf("processed callbacks = %d, want 1", processed)
	}
}

func TestSyncPushesLocalRootBackToWritableSource(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	localBlob := makeTestSyncBlob(t, 0x21020304, uint32(time.Now().Add(30*time.Minute).Unix()))
	remoteBlob := makeTestSyncBlob(t, 0xa1020304, uint32(time.Now().Add(30*time.Minute).Unix()))
	inserted, err := app.storage.InsertSyncBlob(ctx, localBlob)
	if err != nil {
		t.Fatalf("insert local sync blob: %v", err)
	}
	if !inserted {
		t.Fatal("expected local sync blob insert")
	}
	if err := app.Worker.AddBlob(localBlob); err != nil {
		t.Fatalf("add local sync blob to worker: %v", err)
	}

	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{remoteBlob})
	testSource := &recursiveSyncTestSource{
		id:    t.Name(),
		flags: model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable,
		root:  root,
		nodes: nodes,
		blobs: map[proto.SyncBlobID]model.SyncBlob{
			remoteBlob.BlobID: remoteBlob,
		},
	}
	if err := app.Worker.sync(ctx, "", &source{Source: testSource, rating: ratingDefault}); err != nil {
		t.Fatalf("sync writable source: %v", err)
	}

	if len(testSource.pushed) != 1 || testSource.pushed[0] != localBlob.BlobID {
		t.Fatalf("pushed blobs = %v, want only %s", testSource.pushed, localBlob.BlobID.Hex())
	}
	storedRemote, err := app.storage.GetSyncBlobByID(ctx, remoteBlob.BlobID)
	if err != nil {
		t.Fatalf("get imported remote blob: %v", err)
	}
	if storedRemote == nil {
		t.Fatal("expected remote blob to be imported before reverse sync")
	}
}

func TestSyncFixedSourceReceivesAllLocalBlobs(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	expiresAt := uint32(time.Now().Add(30 * time.Minute).Unix())
	localBlobs := make([]model.SyncBlob, 0, 6)
	for i := range 6 {
		blob := makeTestSyncBlob(t, proto.StreamID(0x31000000+i), expiresAt)
		inserted, err := app.storage.InsertSyncBlob(ctx, blob)
		if err != nil {
			t.Fatalf("insert local sync blob %d: %v", i, err)
		}
		if !inserted {
			t.Fatalf("expected local sync blob insert %d", i)
		}
		if err := app.Worker.AddBlob(blob); err != nil {
			t.Fatalf("add local sync blob %d to worker: %v", i, err)
		}
		localBlobs = append(localBlobs, blob)
	}

	remoteBlob := makeTestSyncBlob(t, 0xa1020304, expiresAt)
	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{remoteBlob})
	testSource := &recursiveSyncTestSource{
		id:    t.Name(),
		flags: model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable,
		root:  root,
		nodes: nodes,
		blobs: map[proto.SyncBlobID]model.SyncBlob{
			remoteBlob.BlobID: remoteBlob,
		},
	}
	if err := app.Worker.sync(ctx, "", &source{Source: testSource, rating: ratingDefault}); err != nil {
		t.Fatalf("sync writable source: %v", err)
	}

	if len(testSource.pushed) != len(localBlobs) {
		t.Fatalf("pushed blob count = %d, want %d (%v)", len(testSource.pushed), len(localBlobs), testSource.pushed)
	}
	pushed := make(map[proto.SyncBlobID]struct{}, len(testSource.pushed))
	for _, id := range testSource.pushed {
		pushed[id] = struct{}{}
		if id == remoteBlob.BlobID {
			t.Fatal("did not expect reverse sync to push the source's existing blob")
		}
	}
	localIDs := make(map[proto.SyncBlobID]struct{}, len(localBlobs))
	for _, blob := range localBlobs {
		localIDs[blob.BlobID] = struct{}{}
	}
	for id := range pushed {
		if _, ok := localIDs[id]; !ok {
			t.Fatalf("pushed unexpected blob %s", id.Hex())
		}
	}
}

func TestSyncPushesLocalRootBackToWritableSourceWithNilRoot(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	localBlob := makeTestSyncBlob(t, 0x21020304, uint32(time.Now().Add(30*time.Minute).Unix()))
	inserted, err := app.storage.InsertSyncBlob(ctx, localBlob)
	if err != nil {
		t.Fatalf("insert local sync blob: %v", err)
	}
	if !inserted {
		t.Fatal("expected local sync blob insert")
	}
	if err := app.Worker.AddBlob(localBlob); err != nil {
		t.Fatalf("add local sync blob to worker: %v", err)
	}

	testSource := &recursiveSyncTestSource{
		id:      t.Name(),
		flags:   model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable,
		nilRoot: true,
	}
	if err := app.Worker.sync(ctx, "", &source{Source: testSource, rating: ratingDefault}); err != nil {
		t.Fatalf("sync writable source with nil root: %v", err)
	}

	if len(testSource.pushed) != 1 || testSource.pushed[0] != localBlob.BlobID {
		t.Fatalf("pushed blobs = %v, want only %s", testSource.pushed, localBlob.BlobID.Hex())
	}
}

func TestSyncImportsSourceConfigsBeforeTreeSync(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	currentRecords := app.configs.Records()
	if len(currentRecords) == 0 {
		t.Fatal("expected existing config records")
	}
	testSource := &recursiveSyncTestSource{
		id:      t.Name(),
		configs: []proto.ConfigRecord{currentRecords[0]},
		nilRoot: true,
	}

	if err := app.Worker.sync(ctx, "", &source{Source: testSource, rating: ratingDefault}); err != nil {
		t.Fatalf("sync source: %v", err)
	}

	if testSource.rootLookups != 1 {
		t.Fatalf("root lookups = %d, want 1", testSource.rootLookups)
	}
}

func TestSyncStopsBeforeTreeSyncWhenSourceConfigsFail(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	wantErr := errors.New("configs failed")
	testSource := &recursiveSyncTestSource{
		id:        t.Name(),
		configErr: wantErr,
	}

	err := app.Worker.sync(ctx, "", &source{Source: testSource, rating: ratingDefault})
	if !errors.Is(err, wantErr) {
		t.Fatalf("sync error = %v, want %v", err, wantErr)
	}
	if testSource.rootLookups != 0 {
		t.Fatalf("root lookups = %d, want 0", testSource.rootLookups)
	}
}

func buildRecursiveSyncTree(t *testing.T, blobs []model.SyncBlob) (proto.MessageIndexNode, map[proto.MessageIndexNodeID]proto.MessageIndexNode) {
	t.Helper()

	preload := make(chan model.BlobsTreeInitRecord, len(blobs))
	for _, blob := range blobs {
		preload <- model.BlobsTreeInitRecord{
			SyncBlobID: blob.BlobID,
			ExpiresAt:  blob.ExpiresAt,
		}
	}
	close(preload)

	tree := model.NewBlobsTree(preload)

	root := tree.LatestRoot().Node
	nodes := make(map[proto.MessageIndexNodeID]proto.MessageIndexNode)
	collectRecursiveSyncNodes(t, tree, root, nodes)
	return root, nodes
}

func collectRecursiveSyncNodes(
	t *testing.T,
	tree *model.BlobsTree,
	node proto.MessageIndexNode,
	nodes map[proto.MessageIndexNodeID]proto.MessageIndexNode,
) {
	t.Helper()

	nodeID := node.Hash()
	if _, ok := nodes[nodeID]; ok {
		return
	}
	nodes[nodeID] = node

	if node.Branch == nil {
		return
	}
	for _, childID := range node.Branch.ChildrenIDs {
		if childID == nil {
			continue
		}
		childNode, ok := tree.Node(*childID)
		if !ok {
			t.Fatalf("missing tree node %s", childID.Hex())
		}
		collectRecursiveSyncNodes(t, tree, childNode, nodes)
	}
}

func metricValue(t *testing.T, metric prometheus.Metric) float64 {
	t.Helper()

	snapshot := &dto.Metric{}
	if err := metric.Write(snapshot); err != nil {
		t.Fatalf("write metric: %v", err)
	}
	switch {
	case snapshot.Counter != nil:
		return snapshot.Counter.GetValue()
	case snapshot.Histogram != nil:
		return float64(snapshot.Histogram.GetSampleCount())
	case snapshot.Gauge != nil:
		return snapshot.Gauge.GetValue()
	default:
		t.Fatalf("unsupported metric snapshot: %+v", snapshot)
		return 0
	}
}

func TestRecursiveSyncChecksMetadataBeforeUsingIt(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	blob := makeTestSyncBlob(t, 0x12345678, uint32(time.Now().Unix())+600)
	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{blob})
	hash := root.Hash()
	root.Branch.ChildrenCount++
	if root.Hash() != hash {
		t.Fatal("metadata must preserve the protocol hash")
	}
	remote := &recursiveSyncTestSource{id: t.Name(), root: root, nodes: nodes}
	err := importSnapshot(ctx, app.Worker.validateBlob, "", &root, &source{Source: remote}, &source{Source: app.Worker})
	if !errors.Is(err, proto.ErrSyncSourceInvalidResponse) {
		t.Fatalf("want invalid metadata, got %v", err)
	}
}

func TestRecursiveSyncReportsCollectedSnapshotAsUnavailable(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	blob := makeTestSyncBlob(t, 0x12345678, uint32(time.Now().Unix())+600)
	root, _ := buildRecursiveSyncTree(t, []model.SyncBlob{blob})
	remote := &recursiveSyncTestSource{id: t.Name(), root: root}
	err := importSnapshot(ctx, app.Worker.validateBlob, "", &root, &source{Source: remote}, &source{Source: app.Worker})
	if !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		t.Fatalf("want unavailable snapshot, got %v", err)
	}
}

func TestPushRejectsUnvalidatedInput(t *testing.T) {
	app := newTestService(t)
	defer app.Close()
	for _, payload := range [][]byte{{}, {1, 2, 3}} {
		if err := app.Worker.Push(context.Background(), proto.SyncBlob{Payload: payload}); err == nil {
			t.Fatal("accepted malformed blob")
		}
	}
	expired := makeTestSyncBlob(t, 0x12345678, uint32(time.Now().Unix())-1)
	if err := app.Worker.Push(context.Background(), proto.SyncBlob{ID: expired.BlobID, Payload: expired.Blob}); !errors.Is(err, proto.ErrSyncBlobExpired) {
		t.Fatalf("accepted expired blob: %v", err)
	}
	future := makeTestSyncBlob(t, 0x12345678, uint32(time.Now().Unix())+7200)
	if err := app.Worker.Push(context.Background(), proto.SyncBlob{ID: future.BlobID, Payload: future.Blob}); err == nil {
		t.Fatal("accepted future publication")
	}
	if app.Worker.TotalSyncedMessages() != 0 {
		t.Fatal("invalid input reached the index")
	}
}

func importSnapshot(ctx context.Context, validate BlobValidator, prefix string, node *proto.MessageIndexNode, from, to *source) error {
	localRoot, err := to.GetMessageIndexRoot(ctx)
	if err != nil {
		return err
	}
	return reconcile(ctx, validate, localRoot, node, to, from, []proto.StreamPrefix{proto.StreamPrefix(prefix)}, nil)
}

func TestImportLeafMetricsDistinguishInsertDuplicateAndExport(t *testing.T) {
	t.Parallel()
	app := newTestService(t)
	defer func() { _ = app.Close() }()
	blob := makeTestSyncBlob(t, 0x71020304, uint32(time.Now().Add(30*time.Minute).Unix()))
	remote := &source{Source: &recursiveSyncTestSource{id: t.Name(), blobs: map[proto.SyncBlobID]model.SyncBlob{blob.BlobID: blob}}, rating: ratingDefault}
	local := &source{Source: app.Worker}
	leaf := proto.MessageIndexLeaf{SyncBlobID: blob.BlobID, TTL: blob.ExpiresAt}
	for range 2 {
		if err := importLeaf(context.Background(), app.Worker.validateBlob, leaf, remote, local); err != nil {
			t.Fatal(err)
		}
	}
	destination := &source{Source: &recursiveSyncTestSource{id: t.Name() + "/destination"}}
	if err := importLeaf(context.Background(), app.Worker.validateBlob, leaf, remote, destination); err != nil {
		t.Fatal(err)
	}
	for _, result := range []string{"imported", "duplicate", "exported"} {
		if got := metricValue(t, syncSourceBlobsMetric.WithLabelValues(remote.ID(), result)); got != 1 {
			t.Fatalf("%s count = %v, want 1", result, got)
		}
	}
}

func TestSyncMetricsReportSnapshotFailure(t *testing.T) {
	t.Parallel()
	app := newTestService(t)
	defer func() { _ = app.Close() }()
	remote := &source{Source: &recursiveSyncTestSource{id: t.Name(), rootErr: proto.ErrSyncSourceUnavailable}, rating: ratingDefault}
	err := app.Worker.sync(context.Background(), "", remote)
	if !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		t.Fatalf("sync error = %v", err)
	}
	metric := syncSourceOperationDurationMetric.WithLabelValues(remote.ID(), "sync", syncMetricResult(err)).(prometheus.Metric)
	if got := metricValue(t, metric); got != 1 {
		t.Fatalf("failed sync count = %v, want 1", got)
	}
	unsupported := syncSourceOperationDurationMetric.WithLabelValues(remote.ID(), "sync", "unsupported").(prometheus.Metric)
	if got := metricValue(t, unsupported); got != 0 {
		t.Fatalf("unsupported sync count = %v, want 0", got)
	}
}
