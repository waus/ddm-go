package syncengine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

type coveredTestSource struct {
	*recursiveSyncTestSource
	coverage []proto.StreamPrefix
}

func (s *coveredTestSource) GetSyncState(ctx context.Context) (proto.SyncState, error) {
	root, err := s.GetMessageIndexRoot(ctx)
	return proto.SyncState{Root: root, Coverage: s.coverage}, err
}

func TestShardSelectionSamplesBeforeNarrowing(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	expires := uint32(time.Now().Add(time.Hour).Unix())
	a := makeTestSyncBlob(t, 0x10000000, expires)
	b := makeTestSyncBlob(t, 0x20000000, expires)
	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{a, b})
	remote := &recursiveSyncTestSource{id: "remote", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{a.BlobID: a, b.BlobID: b}}
	policy := NewShardPolicy(1, func(context.Context) ([]proto.StreamID, error) { return []proto.StreamID{0x10000000}, nil })
	state := proto.SyncState{Root: &root, Coverage: []proto.StreamPrefix{""}}
	localPolicy := NewShardPolicy(1, func(context.Context) ([]proto.StreamID, error) { return []proto.StreamID{0x10000000}, nil })
	if err := localPolicy.selectCoverage(ctx, remote, state, app.Worker.validateBlob, true); err != nil {
		t.Fatal(err)
	}
	if len(remote.blobLookups) != 0 {
		t.Fatal("local selection fetched blobs for sampling")
	}
	if !reflect.DeepEqual(localPolicy.Coverage(), []proto.StreamPrefix{"1"}) {
		t.Fatalf("local coverage: %v", localPolicy.Coverage())
	}

	if err := policy.selectCoverage(ctx, remote, state, app.Worker.validateBlob, false); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(policy.Coverage(), []proto.StreamPrefix{"1"}) {
		t.Fatalf("coverage: %v", policy.Coverage())
	}
	if len(remote.blobLookups) != sourceCheckSampleCount {
		t.Fatalf("samples: %d", len(remote.blobLookups))
	}
	remote.blobLookups = nil
	if err := policy.selectCoverage(ctx, remote, state, app.Worker.validateBlob, false); err != nil {
		t.Fatal(err)
	}
	if len(remote.blobLookups) != 0 {
		t.Fatal("unchanged selection triggered sampling")
	}
	root.Branch.ChildrenCount++
	before := policy.Coverage()
	if err := policy.selectCoverage(ctx, remote, state, app.Worker.validateBlob, false); !errors.Is(err, proto.ErrSyncSourceInvalidResponse) {
		t.Fatalf("inflated count accepted: %v", err)
	}
	if !reflect.DeepEqual(policy.Coverage(), before) {
		t.Fatal("invalid sample changed coverage")
	}
}

func TestDisjointRoutedCoverageAndFixedStorage(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	app.Worker.shards.selections = map[proto.StreamID]proto.StreamPrefix{0x10000000: "1"}
	blob := makeTestSyncBlob(t, 0x20000000, uint32(time.Now().Add(time.Hour).Unix()))
	if _, err := app.storage.InsertSyncBlob(ctx, blob); err != nil {
		t.Fatal(err)
	}
	if err := app.Worker.AddBlob(blob); err != nil {
		t.Fatal(err)
	}
	root, nodes := buildRecursiveSyncTree(t, nil)
	remote := &coveredTestSource{recursiveSyncTestSource: &recursiveSyncTestSource{id: "remote", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{}, flags: model.SyncSourceFlagSupportTree | model.SyncSourceFlagWritable | model.SyncSourceFlagRouted}, coverage: []proto.StreamPrefix{"2"}}
	// Keep the receiver's own stream in its existing shard.
	app.Worker.shards.streams = func(context.Context) ([]proto.StreamID, error) { return []proto.StreamID{0x10000000}, nil }
	if err := app.Worker.sync(ctx, "", &source{Source: remote, rating: ratingDefault}); err != nil {
		t.Fatal(err)
	}
	if len(remote.pushed) != 1 || remote.pushed[0] != blob.BlobID {
		t.Fatal("routed sync did not export the remote range")
	}
	remote.pushed = nil
	remote.flags &^= model.SyncSourceFlagRouted
	if err := app.Worker.sync(ctx, "1", &source{Source: remote, rating: ratingDefault}); err != nil {
		t.Fatal(err)
	}
	if len(remote.pushed) != 1 || remote.pushed[0] != blob.BlobID {
		t.Fatal("fixed storage did not receive outgoing outside local shard")
	}
}

func TestOutgoingDeliveryChecksCoverageAndPresence(t *testing.T) {
	ctx := context.Background()
	blob := makeTestSyncBlob(t, 0x20000000, uint32(time.Now().Add(time.Hour).Unix()))
	root, nodes := buildRecursiveSyncTree(t, nil)
	remote := &coveredTestSource{recursiveSyncTestSource: &recursiveSyncTestSource{id: "peer", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{}}, coverage: []proto.StreamPrefix{"1"}}
	outgoing := proto.SyncBlob{ID: blob.BlobID, Payload: blob.Blob}
	if err := deliverToShard(ctx, remote, 0x20000000, outgoing); !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		t.Fatalf("wrong coverage: %v", err)
	}
	remote.coverage = []proto.StreamPrefix{"2"}
	if err := deliverToShard(ctx, remote, 0x20000000, outgoing); err != nil {
		t.Fatal(err)
	}
	remote.blobs[blob.BlobID] = blob
	if err := deliverToShard(ctx, remote, 0x20000000, outgoing); err != nil {
		t.Fatal(err)
	}
	if len(remote.pushed) != 1 {
		t.Fatalf("duplicate delivery: %d", len(remote.pushed))
	}
}

func TestOutgoingQueueTracksLocalBlobsAndReceipts(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	now := uint32(time.Now().Unix())
	local := makeTestSyncBlob(t, 0x10000000, now+3600)
	local.Source = model.SyncBlobSourceLocal
	imported := makeTestSyncBlob(t, 0x20000000, now+3600)
	imported.Source = model.SyncBlobSourceImported
	for _, b := range []model.SyncBlob{local, imported} {
		if _, err := app.storage.InsertSyncBlob(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	queue := app.storage
	ids, err := queue.PendingOutgoing(ctx, now, 16, 3)
	if err != nil || len(ids) != 1 || ids[0] != local.BlobID {
		t.Fatalf("pending %v: %v", ids, err)
	}
	for _, peer := range []string{"a", "a", "b"} {
		if err = queue.ConfirmOutgoing(ctx, local.BlobID, peer); err != nil {
			t.Fatal(err)
		}
	}
	peers, err := queue.OutgoingPeers(ctx, local.BlobID)
	if err != nil || len(peers) != 2 {
		t.Fatalf("receipts: %v %v", peers, err)
	}
	if err = queue.MarkOutgoingAttempt(ctx, local.BlobID, now+30); err != nil {
		t.Fatal(err)
	}
	ids, err = queue.PendingOutgoing(ctx, now, 16, 3)
	if err != nil || len(ids) != 0 {
		t.Fatal("retry delay ignored")
	}
	ids, err = queue.PendingOutgoing(ctx, now+30, 16, 3)
	if err != nil || len(ids) != 1 {
		t.Fatal("retry missing")
	}
	if err = queue.ConfirmOutgoing(ctx, local.BlobID, "c"); err != nil {
		t.Fatal(err)
	}
	ids, err = queue.PendingOutgoing(ctx, now+30, 16, 3)
	if err != nil || len(ids) != 0 {
		t.Fatal("completed delivery still pending")
	}
	if err = app.storage.DeleteSyncBlobByID(ctx, local.BlobID); err != nil {
		t.Fatal(err)
	}
	peers, err = queue.OutgoingPeers(ctx, local.BlobID)
	if err != nil || len(peers) != 0 {
		t.Fatal("orphan receipts")
	}
}

func TestSplitDepthDoesNotLimitMessagesInSelectedStream(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	stream := proto.StreamID(0x12345678)
	app.Worker.shards = NewShardPolicy(1, func(context.Context) ([]proto.StreamID, error) { return []proto.StreamID{stream}, nil })
	expires := uint32(time.Now().Add(30 * time.Minute).Unix())
	a := makeTestSyncBlob(t, stream, expires)
	b := makeTestSyncBlob(t, stream, expires+1)
	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{a, b})
	remote := &recursiveSyncTestSource{id: "dense-stream", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{a.BlobID: a, b.BlobID: b}}
	if err := app.Worker.sync(ctx, "", &source{Source: remote, rating: ratingDefault}); err != nil {
		t.Fatal(err)
	}
	coverage := app.Worker.shards.Coverage()
	if len(coverage) != 1 || len(coverage[0]) != MaxSplit {
		t.Fatalf("depth: %v", coverage)
	}
	if app.Worker.TotalSyncedMessages() != 2 {
		t.Fatal("leaf target truncated the selected stream")
	}
}

func TestAccountsKeepIndependentSelectionsWhenCoverageMerges(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	streams := []proto.StreamID{0x10000000, 0x20000000}
	policy := NewShardPolicy(1, func(context.Context) ([]proto.StreamID, error) { return streams, nil })
	expires := uint32(time.Now().Add(30 * time.Minute).Unix())
	a := makeTestSyncBlob(t, streams[0], expires)
	b := makeTestSyncBlob(t, streams[1], expires)
	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{a, b})
	remote := &recursiveSyncTestSource{id: "remote", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{a.BlobID: a, b.BlobID: b}}
	if err := policy.selectCoverage(ctx, remote, proto.SyncState{Root: &root, Coverage: []proto.StreamPrefix{""}}, app.Worker.validateBlob, false); err != nil {
		t.Fatal(err)
	}
	want := []proto.StreamPrefix{"1", "2"}
	if !reflect.DeepEqual(policy.Coverage(), want) {
		t.Fatal(policy.Coverage())
	}
	streams = append(streams, 0x30000000)
	if err := policy.selectCoverage(ctx, remote, proto.SyncState{}, app.Worker.validateBlob, false); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(policy.Coverage(), []proto.StreamPrefix{""}) {
		t.Fatal("ranges did not merge")
	}
	streams = streams[:2]
	if err := policy.selectCoverage(ctx, remote, proto.SyncState{}, app.Worker.validateBlob, false); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(policy.Coverage(), want) {
		t.Fatalf("account selections lost: %v", policy.Coverage())
	}
}

func TestPeriodicReassessmentUsesFreshPeersAndLocalDensity(t *testing.T) {
	ctx := context.Background()
	app := newTestService(t)
	defer app.Close()
	now := time.Now()
	policy := NewShardPolicy(1, func(context.Context) ([]proto.StreamID, error) { return []proto.StreamID{0x10000000}, nil })
	policy.now = func() time.Time { return now }
	expires := uint32(time.Now().Add(30 * time.Minute).Unix())
	a := makeTestSyncBlob(t, 0x10000000, expires)
	b := makeTestSyncBlob(t, 0x20000000, expires)
	root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{a, b})
	remote := &recursiveSyncTestSource{id: "remote", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{a.BlobID: a, b.BlobID: b}}
	dense := proto.SyncState{Root: &root, Coverage: []proto.StreamPrefix{""}}
	observe := func(state proto.SyncState, local bool) {
		t.Helper()
		if err := policy.selectCoverage(ctx, remote, state, app.Worker.validateBlob, local); err != nil {
			t.Fatal(err)
		}
	}
	want := func(prefix proto.StreamPrefix) {
		t.Helper()
		if !reflect.DeepEqual(policy.Coverage(), []proto.StreamPrefix{prefix}) {
			t.Fatalf("coverage %v, want %q", policy.Coverage(), prefix)
		}
	}
	observe(proto.SyncState{}, true)
	observe(dense, false)
	want("1")
	now = now.Add(9 * time.Minute)
	observe(dense, false)
	observe(proto.SyncState{}, true)
	want("1")
	now = now.Add(time.Minute)
	observe(proto.SyncState{}, true)
	want("1") // fresh remote evidence
	now = now.Add(ShardReassessmentInterval)
	observe(dense, true)
	want("1") // local evidence survives peer loss
	now = now.Add(ShardReassessmentInterval)
	observe(proto.SyncState{}, true)
	want("")
	observe(dense, false)
	want("1") // narrowing does not wait for the timer
}

func TestShardSelectionFixtures(t *testing.T) {
	raw, err := os.ReadFile("testdata/shard_selection.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name                       string
		Target                     uint32
		Leaves, Accounts, Coverage []string
	}
	if err = json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			app := newTestService(t)
			defer app.Close()
			ctx := context.Background()
			var accounts []proto.StreamID
			for _, raw := range c.Accounts {
				stream, err := proto.ParseStreamIDHex(raw)
				if err != nil {
					t.Fatal(err)
				}
				accounts = append(accounts, stream)
			}
			blobs := []model.SyncBlob{}
			byID := map[proto.SyncBlobID]model.SyncBlob{}
			for i, raw := range c.Leaves {
				stream, err := proto.ParseStreamIDHex(raw)
				if err != nil {
					t.Fatal(err)
				}
				blob := makeTestSyncBlob(t, stream, uint32(time.Now().Add(30*time.Minute).Unix())+uint32(i))
				blobs = append(blobs, blob)
				byID[blob.BlobID] = blob
			}
			root, nodes := buildRecursiveSyncTree(t, blobs)
			remote := &recursiveSyncTestSource{id: "fixture", root: root, nodes: nodes, blobs: byID}
			policy := NewShardPolicy(c.Target, func(context.Context) ([]proto.StreamID, error) { return accounts, nil })
			if err := policy.selectCoverage(ctx, remote, proto.SyncState{Root: &root}, app.Worker.validateBlob, false); err != nil {
				t.Fatal(err)
			}
			var want []proto.StreamPrefix
			for _, p := range c.Coverage {
				want = append(want, proto.StreamPrefix(p))
			}
			if !reflect.DeepEqual(policy.Coverage(), want) {
				t.Fatalf("coverage %v, want %v", policy.Coverage(), want)
			}
		})
	}
}

type blockedShardSource struct {
	*recursiveSyncTestSource
	entered, release chan struct{}
	once             sync.Once
}

func (s *blockedShardSource) GetMessageIndexNode(ctx context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	s.once.Do(func() { close(s.entered); <-s.release })
	return s.recursiveSyncTestSource.GetMessageIndexNode(ctx, id)
}

func TestShardObservationCompletionOrderAndAccountChanges(t *testing.T) {
	for _, scenario := range []string{"newer_snapshot", "removed_account", "expired_observation"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			app := newTestService(t)
			defer app.Close()
			accounts := []proto.StreamID{0x10000000}
			var accountsMu sync.Mutex
			now := time.Now()
			var clockMu sync.Mutex
			policy := NewShardPolicy(1, func(context.Context) ([]proto.StreamID, error) {
				accountsMu.Lock()
				defer accountsMu.Unlock()
				return append([]proto.StreamID(nil), accounts...), nil
			})
			policy.now = func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return now }
			a := makeTestSyncBlob(t, 0x10000000, uint32(now.Add(30*time.Minute).Unix()))
			b := makeTestSyncBlob(t, 0x20000000, a.ExpiresAt)
			root, nodes := buildRecursiveSyncTree(t, []model.SyncBlob{a, b})
			old := &blockedShardSource{recursiveSyncTestSource: &recursiveSyncTestSource{id: "peer", root: root, nodes: nodes, blobs: map[proto.SyncBlobID]model.SyncBlob{a.BlobID: a, b.BlobID: b}}, entered: make(chan struct{}), release: make(chan struct{})}
			finished := make(chan error, 1)
			go func() {
				finished <- policy.selectCoverage(ctx, old, proto.SyncState{Root: &root}, app.Worker.validateBlob, false)
			}()
			<-old.entered
			switch scenario {
			case "newer_snapshot":
				newer := &recursiveSyncTestSource{id: "peer"}
				if err := policy.selectCoverage(ctx, newer, proto.SyncState{}, app.Worker.validateBlob, false); err != nil {
					t.Fatal(err)
				}
			case "removed_account":
				accountsMu.Lock()
				accounts = []proto.StreamID{0x30000000}
				accountsMu.Unlock()
			case "expired_observation":
				clockMu.Lock()
				now = now.Add(ShardReassessmentInterval)
				clockMu.Unlock()
			}
			close(old.release)
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(policy.Coverage(), []proto.StreamPrefix{""}) {
				t.Fatalf("late observation changed coverage: %v", policy.Coverage())
			}
			if scenario == "removed_account" {
				if _, ok := policy.selections[0x10000000]; ok {
					t.Fatal("removed account restored")
				}
			}
		})
	}
}
