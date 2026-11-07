package syncengine

import (
	"context"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

type testPoolSource struct {
	id          string
	exchangeKey string
	flags       model.SyncSourceFlags
	root        *proto.MessageIndexNode
	stopped     bool
}

func (s *testPoolSource) PeerExchangeKey() string {
	if s.exchangeKey != "" {
		return s.exchangeKey
	}
	return "source:" + s.id
}

func (s *testPoolSource) ID() string {
	return s.id
}

func (s *testPoolSource) Flags() model.SyncSourceFlags {
	return s.flags
}

func (s *testPoolSource) DiscoverPeers(context.Context) ([]string, error) {
	return nil, nil
}

func (s *testPoolSource) Stop() {
	s.stopped = true
}

func (s *testPoolSource) GetConfigs(context.Context) ([]proto.ConfigRecord, error) {
	return nil, nil
}

func (s *testPoolSource) GetMessageIndexRoot(context.Context) (*proto.MessageIndexNode, error) {
	if s.root == nil {
		return nil, nil
	}
	root := *s.root
	return &root, nil
}

func (s *testPoolSource) GetMessageIndexNode(context.Context, proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	return nil, nil
}

func (s *testPoolSource) GetSyncBlobs(context.Context, []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	return nil, nil
}

func (s *testPoolSource) Push(context.Context, proto.SyncBlob) error {
	return nil
}

type testPeerStorage struct {
	upserted     []model.Peer
	deleteCutoff time.Time
}

func (s *testPeerStorage) UpsertPeers(_ context.Context, peers []model.Peer) error {
	s.upserted = append([]model.Peer(nil), peers...)
	return nil
}

func (s *testPeerStorage) DeletePeersLastOnlineBefore(_ context.Context, cutoff time.Time) (int, error) {
	s.deleteCutoff = cutoff
	return 0, nil
}

type testRestoreTransport struct {
	prefix string
}

func (s *testRestoreTransport) ProtocolName() string {
	return "test"
}

func (s *testRestoreTransport) PeerMatch(id string) bool {
	return len(id) >= len(s.prefix) && id[:len(s.prefix)] == s.prefix
}

func (s *testRestoreTransport) CreatePeerSource(_ context.Context, id string) (model.Source, error) {
	return &testPoolSource{id: id, flags: model.SyncSourceFlagSupportTree}, nil
}

func TestSourceRootSuccessMarksPeerForSave(t *testing.T) {
	t.Parallel()

	storage := &testPeerStorage{}
	pool := newSourcesPool(storage)
	root := proto.MessageIndexNode{Leaf: &proto.MessageIndexLeaf{}}
	raw := &testPoolSource{id: "peer-a", flags: model.SyncSourceFlagSupportTree, root: &root}
	added, err := pool.Add(raw)
	if err != nil {
		t.Fatalf("add source: %v", err)
	}
	if !added {
		t.Fatal("expected source to be added")
	}

	wrapped := pool.sources[raw.id]
	if _, err := wrapped.getMessageIndexRoot(context.Background()); err != nil {
		t.Fatalf("get root: %v", err)
	}
	if err := pool.saveUpdatedPeers(context.Background()); err != nil {
		t.Fatalf("save peers: %v", err)
	}

	if len(storage.upserted) != 1 {
		t.Fatalf("upserted peers len = %d, want 1", len(storage.upserted))
	}
	if storage.upserted[0].ID != raw.id {
		t.Fatalf("upserted peer id = %q, want %q", storage.upserted[0].ID, raw.id)
	}
	if storage.upserted[0].LastOnlineAt.IsZero() {
		t.Fatal("expected last_online_at to be set")
	}
	if storage.deleteCutoff.IsZero() {
		t.Fatal("expected stale peer cleanup")
	}

	storage.upserted = nil
	if err := pool.saveUpdatedPeers(context.Background()); err != nil {
		t.Fatalf("save peers again: %v", err)
	}
	if len(storage.upserted) != 0 {
		t.Fatalf("second save upserted peers len = %d, want 0", len(storage.upserted))
	}
}

func TestRegisterTransportRestoresStoredPeerSources(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	app := newTestService(t)
	defer func() { _ = app.Close() }()

	createdAt := time.Now().Add(-3 * time.Hour).UTC()
	lastOnlineAt := time.Now().Add(-30 * time.Minute).UTC()
	storedPeer := model.Peer{
		ID:           "stored://peer-a",
		CreatedAt:    createdAt,
		LastOnlineAt: lastOnlineAt,
		Rating:       ratingDefault + 0.5,
	}
	if err := app.storage.UpsertPeers(ctx, []model.Peer{storedPeer}); err != nil {
		t.Fatalf("upsert stored peer: %v", err)
	}

	if err := app.Worker.RegisterTransport(ctx, &testRestoreTransport{prefix: "stored://"}); err != nil {
		t.Fatalf("register restore transport: %v", err)
	}

	app.Worker.sources.mutex.Lock()
	restored := app.Worker.sources.sources[storedPeer.ID]
	app.Worker.sources.mutex.Unlock()
	if restored == nil {
		t.Fatal("expected stored peer source to be restored")
	}
	snapshot := restored.snapshot()
	if snapshot.rating != storedPeer.Rating {
		t.Fatalf("restored rating = %v, want %v", snapshot.rating, storedPeer.Rating)
	}
	if !snapshot.lastOnlineAt.Equal(lastOnlineAt) {
		t.Fatalf("restored last_online_at = %s, want %s", snapshot.lastOnlineAt, lastOnlineAt)
	}
}

func TestGetActiveDropsStaleOnlineSources(t *testing.T) {
	t.Parallel()

	pool := newSourcesPool(nil)
	freshRaw := &testPoolSource{id: "fresh"}
	staleRaw := &testPoolSource{id: "stale"}
	if _, err := pool.Add(freshRaw); err != nil {
		t.Fatalf("add fresh source: %v", err)
	}
	if _, err := pool.Add(staleRaw); err != nil {
		t.Fatalf("add stale source: %v", err)
	}
	pool.sources["fresh"].markOnline(time.Now().Add(-time.Hour))
	pool.sources["stale"].markOnline(time.Now().Add(-49 * time.Hour))

	active := pool.getActive(10)
	if len(active) != 1 || active[0].ID() != "fresh" {
		t.Fatalf("active sources = %v, want only fresh", sourceIDs(active))
	}
	if !staleRaw.stopped {
		t.Fatal("expected stale source to be stopped")
	}
}

func TestGetActiveDropsNeverOnlineSourcesAfterStartupWindow(t *testing.T) {
	t.Parallel()

	pool := newSourcesPool(nil)
	freshRaw := &testPoolSource{id: "new"}
	staleRaw := &testPoolSource{id: "never-online"}
	if _, err := pool.Add(freshRaw); err != nil {
		t.Fatalf("add new source: %v", err)
	}
	if _, err := pool.Add(staleRaw); err != nil {
		t.Fatalf("add never-online source: %v", err)
	}
	pool.sources["new"].createdAt = time.Now().Add(-30 * time.Minute)
	pool.sources["never-online"].createdAt = time.Now().Add(-2 * time.Hour)

	active := pool.getActive(10)
	if len(active) != 1 || active[0].ID() != "new" {
		t.Fatalf("active sources = %v, want only new", sourceIDs(active))
	}
	if !staleRaw.stopped {
		t.Fatal("expected never-online source to be stopped")
	}
}

func TestPeerExchangeSourcesDeduplicateTransportIdentity(t *testing.T) {
	t.Parallel()

	pool := newSourcesPool(nil)
	first := &testPoolSource{
		id:          "/ip4/203.0.113.10/tcp/23708/p2p/12D3KooWExJJD1k9TbazGNBgPWBnkV3doDhbUu4hgnKzSwjKsroA",
		flags:       model.SyncSourceFlagSupportPeerExchange,
		exchangeKey: "p2p:12D3KooWExJJD1k9TbazGNBgPWBnkV3doDhbUu4hgnKzSwjKsroA",
	}
	second := &testPoolSource{
		id:          "/ip4/203.0.113.11/tcp/23708/p2p/12D3KooWExJJD1k9TbazGNBgPWBnkV3doDhbUu4hgnKzSwjKsroA",
		flags:       model.SyncSourceFlagSupportPeerExchange,
		exchangeKey: "p2p:12D3KooWExJJD1k9TbazGNBgPWBnkV3doDhbUu4hgnKzSwjKsroA",
	}
	other := &testPoolSource{
		id:    "custom://peer",
		flags: model.SyncSourceFlagSupportPeerExchange,
	}
	for _, source := range []*testPoolSource{first, second, other} {
		if _, err := pool.Add(source); err != nil {
			t.Fatalf("add source %q: %v", source.ID(), err)
		}
	}

	sources := pool.peerExchangeSources()
	if len(sources) != 2 {
		t.Fatalf("peer exchange sources len = %d, want 2", len(sources))
	}
	keys := make(map[string]int, len(sources))
	for _, source := range sources {
		keys[peerExchangeSourceKey(source)]++
	}
	if keys["p2p:12D3KooWExJJD1k9TbazGNBgPWBnkV3doDhbUu4hgnKzSwjKsroA"] != 1 {
		t.Fatalf("p2p peer source count = %d, want 1", keys["p2p:12D3KooWExJJD1k9TbazGNBgPWBnkV3doDhbUu4hgnKzSwjKsroA"])
	}
	if keys["source:custom://peer"] != 1 {
		t.Fatalf("custom source count = %d, want 1", keys["source:custom://peer"])
	}
}

func TestSelectActiveSourcesIncludesBadAndOldQuota(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC)
	var sources []*source
	for idx := 0; idx < 12; idx++ {
		sources = append(sources, testSelectionSource(t, "healthy-recent", idx, ratingDefault, now.Add(-time.Minute)))
	}
	for idx := 0; idx < 3; idx++ {
		sources = append(sources, testSelectionSource(t, "bad-recent", idx, ratingDefault/2, now.Add(-time.Minute)))
	}
	for idx := 0; idx < 3; idx++ {
		sources = append(sources, testSelectionSource(t, "healthy-old", idx, ratingDefault, now.Add(-2*time.Hour)))
	}

	active := selectActiveSources(sources, now, 10)
	if len(active) != 10 {
		t.Fatalf("active len = %d, want 10", len(active))
	}

	var hasBad, hasOld bool
	for _, item := range active {
		snapshot := item.snapshot()
		if snapshot.rating < ratingDefault {
			hasBad = true
		}
		if snapshot.lastOnlineAt.Before(now.Add(-sourceOnlineWindow)) {
			hasOld = true
		}
	}
	if !hasBad {
		t.Fatalf("expected at least one low-rated source in %v", sourceIDs(active))
	}
	if !hasOld {
		t.Fatalf("expected at least one old-online source in %v", sourceIDs(active))
	}
}

func testSelectionSource(t *testing.T, prefix string, idx int, rating float64, lastOnlineAt time.Time) *source {
	t.Helper()
	raw := &testPoolSource{id: prefix + "-" + string(rune('a'+idx))}
	return &source{
		Source:       raw,
		createdAt:    lastOnlineAt.Add(-time.Hour),
		lastOnlineAt: lastOnlineAt,
		rating:       rating,
	}
}

func sourceIDs(sources []*source) []string {
	out := make([]string, 0, len(sources))
	for _, item := range sources {
		out = append(out, item.ID())
	}
	return out
}
