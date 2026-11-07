package p2p

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	ma "github.com/multiformats/go-multiaddr"
)

func newSyncSourceClientForTests(upstream string) (*P2PClient, error) {
	localHost, err := libp2p.New(
		libp2p.NoListenAddrs,
		libp2p.EnableRelay(),
		libp2p.EnableHolePunching(),
	)
	if err != nil {
		return nil, fmt.Errorf("create libp2p client host: %w", err)
	}
	client, err := newSyncSourceClient(localHost, upstream, localHost.Close)
	if err != nil {
		_ = localHost.Close()
		return nil, err
	}
	return client, nil
}

func newSyncSourceClient(localHost host.Host, upstream string, stop func() error) (*P2PClient, error) {
	id, peerInfo, err := parseSyncSourceUpstream(upstream)
	if err != nil {
		return nil, err
	}
	localHost.Peerstore().AddAddrs(peerInfo.ID, peerInfo.Addrs, peerstore.PermanentAddrTTL)
	return &P2PClient{
		id:   id,
		host: localHost,
		peer: *peerInfo,
	}, nil
}

func TestSyncSourceP2PRoundTrip(t *testing.T) {
	source := newTestSyncSource()
	blobID := proto.SyncBlobID{0x01, 0x02, 0x03, 0x04, 0x05}
	source.blobs[blobID] = []byte("blob payload")

	root := proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{SyncBlobID: blobID, TTL: 3600},
	}
	source.setRootNode(root)

	server, cancel, done := startTestServer(t, source, nil)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("server run: %v", err)
		}
	}()

	clientAddr := waitForServerAddr(t, server)
	client, err := newSyncSourceClientForTests(clientAddr)
	if err != nil {
		t.Fatalf("new p2p client: %v", err)
	}

	configs, err := client.GetConfigs(context.Background())
	if err != nil {
		t.Fatalf("get configs: %v", err)
	}
	if len(configs) != 1 {
		t.Fatalf("configs len = %d, want 1", len(configs))
	}
	version, err := configs[0].Version()
	if err != nil {
		t.Fatalf("parse config version: %v", err)
	}
	if version != 1 {
		t.Fatalf("config version = %d, want 1", version)
	}

	blobs, err := client.GetSyncBlobs(context.Background(), []proto.SyncBlobID{blobID, {0xff}})
	if err != nil {
		t.Fatalf("get sync blobs: %v", err)
	}
	if len(blobs) != 2 {
		t.Fatalf("blobs len = %d, want 2", len(blobs))
	}
	if blobs[0] == nil {
		t.Fatalf("expected first blob result")
	}
	if string(blobs[0].Payload) != "blob payload" {
		t.Fatalf("unexpected payload %q", string(blobs[0].Payload))
	}
	if blobs[1] != nil {
		t.Fatalf("expected second blob result to be nil")
	}

	state, stateErr := client.GetSyncState(context.Background())
	if stateErr != nil || len(state.Coverage) != 1 || state.Coverage[0] != "" || state.Root == nil {
		t.Fatalf("sync state: %+v %v", state, stateErr)
	}
	loadedRoot, err := client.GetMessageIndexRoot(context.Background())
	if err != nil {
		t.Fatalf("get root: %v", err)
	}
	if loadedRoot == nil || loadedRoot.Leaf == nil {
		t.Fatalf("expected non-nil root leaf")
	}

	nodeID := loadedRoot.Hash()
	loadedNode, err := client.GetMessageIndexNode(context.Background(), nodeID)
	if err != nil {
		t.Fatalf("get node: %v", err)
	}
	if loadedNode == nil {
		t.Fatalf("expected non-nil node")
	}
	if loadedNode.Hash() != nodeID {
		t.Fatalf("node hash mismatch")
	}

	pushed := proto.SyncBlob{
		ID:      proto.SyncBlobID{0xde, 0xad, 0xbe, 0xef},
		Payload: []byte("pushed over p2p"),
	}
	if err := client.Push(context.Background(), pushed); err != nil {
		t.Fatalf("push blob: %v", err)
	}
	if len(source.pushed) != 1 {
		t.Fatalf("pushed blobs len = %d, want 1", len(source.pushed))
	}
	if source.pushed[0].ID != pushed.ID {
		t.Fatalf("pushed blob id = %s, want %s", source.pushed[0].ID.Hex(), pushed.ID.Hex())
	}
	if got := string(source.pushed[0].Payload); got != string(pushed.Payload) {
		t.Fatalf("pushed payload = %q, want %q", got, string(pushed.Payload))
	}
}

func TestSyncSourceP2PDoesNotExportUnverifiedInboundSocketAddr(t *testing.T) {
	source := newTestSyncSource()
	source.setRootNode(proto.MessageIndexNode{
		Leaf: &proto.MessageIndexLeaf{TTL: 3600},
	})
	server, cancel, done := startTestServer(t, source, nil)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("server run: %v", err)
		}
	}()

	client, err := newSyncSourceClientForTests(waitForServerAddr(t, server))
	if err != nil {
		t.Fatalf("new p2p client: %v", err)
	}
	defer func() {
		if err := client.host.Close(); err != nil {
			t.Fatalf("close client host: %v", err)
		}
	}()

	if _, err := client.GetMessageIndexRoot(context.Background()); err != nil {
		t.Fatalf("get root: %v", err)
	}
	if containsPeerAddrString(server.discoveryPeers(), client.host.ID()) {
		t.Fatalf("unexpected unverified inbound requester %s in discovery peers: %v", client.host.ID(), server.discoveryPeers())
	}
}

func TestSyncSourceP2PUnavailable(t *testing.T) {
	source := &testSyncSource{unavailable: true}
	server, cancel, done := startTestServer(t, source, nil)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("server run: %v", err)
		}
	}()

	client, err := newSyncSourceClientForTests(waitForServerAddr(t, server))
	if err != nil {
		t.Fatalf("new p2p client: %v", err)
	}

	_, err = client.GetConfigs(context.Background())
	if !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		t.Fatalf("expected ErrSyncSourceUnavailable, got %v", err)
	}
}

func TestSyncSourceP2PPEXRoundTrip(t *testing.T) {
	source := newTestSyncSource()
	server, cancel, done := startTestServer(t, source, nil)
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("server run: %v", err)
		}
	}()

	client, err := newSyncSourceClientForTests(waitForServerAddr(t, server))
	if err != nil {
		t.Fatalf("new p2p client: %v", err)
	}

	remotePeerID := client.host.ID()
	remoteAddr := ma.StringCast("/ip4/8.8.8.8/tcp/4001")
	server.discovered.upsert(peer.AddrInfo{
		ID:    remotePeerID,
		Addrs: []ma.Multiaddr{remoteAddr},
	}, time.Now().UTC())
	server.discovered.markHealthy(remotePeerID, remoteAddr, time.Now().UTC())
	otherPeerID, err := peer.Decode("QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa")
	if err != nil {
		t.Fatalf("decode second peer id: %v", err)
	}
	otherAddr := ma.StringCast("/ip4/1.1.1.1/tcp/4001")
	server.discovered.upsert(peer.AddrInfo{
		ID:    otherPeerID,
		Addrs: []ma.Multiaddr{otherAddr},
	}, time.Now().UTC())
	server.discovered.markHealthy(otherPeerID, otherAddr, time.Now().UTC())

	peers, err := client.requestPeerExchange()
	if err != nil {
		t.Fatalf("pex: %v", err)
	}
	want, err := peerAddrWithID(otherPeerID, otherAddr)
	if err != nil {
		t.Fatalf("build expected peer addr: %v", err)
	}
	if len(peers) != 1 || peers[0] != want {
		t.Fatalf("pex peers = %v, want [%q]", peers, want)
	}
}

func TestServerKeepsPersistentIdentityAcrossRestarts(t *testing.T) {
	t.Parallel()

	storage, err := db.OpenStorage(filepath.Join(t.TempDir(), db.FileName))
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	firstPeerID := runServerAndWaitPeerID(t, newTestSyncSource(), storage)
	secondPeerID := runServerAndWaitPeerID(t, newTestSyncSource(), storage)
	if firstPeerID != secondPeerID {
		t.Fatalf("expected persistent peer id, got first=%s second=%s", firstPeerID, secondPeerID)
	}
}

func TestPublicRelayResourcesAreBounded(t *testing.T) {
	t.Parallel()

	resources := publicRelayResources()
	if resources.MaxReservations != publicRelayMaxReservations {
		t.Fatalf("max reservations = %d, want %d", resources.MaxReservations, publicRelayMaxReservations)
	}
	if resources.MaxCircuits != publicRelayMaxCircuits {
		t.Fatalf("max circuits = %d, want %d", resources.MaxCircuits, publicRelayMaxCircuits)
	}
	if resources.MaxReservationsPerIP != publicRelayMaxReservationsPerIP {
		t.Fatalf("max reservations per ip = %d, want %d", resources.MaxReservationsPerIP, publicRelayMaxReservationsPerIP)
	}
	if resources.MaxReservationsPerASN != publicRelayMaxReservationsPerASN {
		t.Fatalf("max reservations per asn = %d, want %d", resources.MaxReservationsPerASN, publicRelayMaxReservationsPerASN)
	}
	if resources.ReservationTTL != publicRelayReservationTTL {
		t.Fatalf("reservation ttl = %s, want %s", resources.ReservationTTL, publicRelayReservationTTL)
	}
	if resources.Limit == nil {
		t.Fatal("relay limit is nil")
	}
	if resources.Limit.Duration != publicRelayPerConnectionDurationLimit {
		t.Fatalf("relay duration limit = %s, want %s", resources.Limit.Duration, publicRelayPerConnectionDurationLimit)
	}
	if resources.Limit.Data != publicRelayPerConnectionDataLimit {
		t.Fatalf("relay data limit = %d, want %d", resources.Limit.Data, publicRelayPerConnectionDataLimit)
	}
}

func TestFullP2PAddrsIncludeRelaySelfPeerstoreAddrs(t *testing.T) {
	t.Parallel()

	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("create libp2p host: %v", err)
	}
	defer func() { _ = h.Close() }()

	relay, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatalf("create relay host: %v", err)
	}
	defer func() { _ = relay.Close() }()

	relayAddr := relay.Addrs()[0]
	relaySuffix := ma.StringCast("/p2p/" + relay.ID().String() + "/p2p-circuit")
	relayCircuitAddr := relayAddr.Encapsulate(relaySuffix)
	nonRelayAddr := ma.StringCast("/dns4/direct.example/tcp/4012")
	h.Peerstore().AddAddr(h.ID(), relayCircuitAddr, peerstore.PermanentAddrTTL)
	h.Peerstore().AddAddr(h.ID(), nonRelayAddr, peerstore.PermanentAddrTTL)

	peerSuffix, err := ma.NewMultiaddr("/p2p/" + h.ID().String())
	if err != nil {
		t.Fatalf("make peer suffix: %v", err)
	}
	relayWant := relayCircuitAddr.Encapsulate(peerSuffix).String()
	nonRelayWant := nonRelayAddr.Encapsulate(peerSuffix).String()

	addrs := fullP2PAddrs(h)
	if !containsString(addrs, relayWant) {
		t.Fatalf("expected relay self peerstore address in full addrs, want %q in %v", relayWant, addrs)
	}
	if containsString(addrs, nonRelayWant) {
		t.Fatalf("expected non-relay self peerstore address to be filtered out, got %q in %v", nonRelayWant, addrs)
	}
}

func containsString(items []string, needle string) bool {
	for _, item := range items {
		if item == needle {
			return true
		}
	}
	return false
}

func containsDiscoveredPeer(peers []peer.AddrInfo, needle peer.ID) bool {
	for _, item := range peers {
		if item.ID == needle {
			return true
		}
	}
	return false
}

func containsPeerAddrString(addrs []string, needle peer.ID) bool {
	for _, addr := range addrs {
		info, err := peer.AddrInfoFromString(addr)
		if err == nil && info.ID == needle {
			return true
		}
	}
	return false
}

func runServerAndWaitPeerID(t *testing.T, source proto.Source, store identityStore) string {
	t.Helper()
	server, cancel, done := startTestServer(t, source, store)
	addr := waitForServerAddr(t, server)
	peerInfo, err := peer.AddrInfoFromString(addr)
	if err != nil {
		t.Fatalf("parse server peer info: %v", err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("server run: %v", err)
	}
	return peerInfo.ID.String()
}

func startTestServer(t *testing.T, source proto.Source, store identityStore) (*Server, context.CancelFunc, <-chan error) {
	t.Helper()
	if store == nil {
		store = &testIdentityStore{}
	}
	server := newServer(source, store, false)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- server.Run(ctx, []string{"/ip4/127.0.0.1/tcp/0"})
	}()
	return server, cancel, done
}

type testIdentityStore struct {
	mu         sync.Mutex
	privateKey []byte
}

func (s *testIdentityStore) GetP2PIdentityPrivateKey(context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.privateKey...), nil
}

func (s *testIdentityStore) UpsertP2PIdentityPrivateKey(_ context.Context, privateKey []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.privateKey = append([]byte(nil), privateKey...)
	return nil
}

func waitForServerAddr(t *testing.T, server *Server) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		addrs := serverAddrs(server)
		for _, addr := range addrs {
			if strings.Contains(addr, "/ip4/127.0.0.1/tcp/") {
				return addr
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for libp2p server address: %v", addrs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func serverAddrs(server *Server) []string {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.host == nil {
		return nil
	}
	return fullP2PAddrs(server.host)
}

type testSyncSource struct {
	configs     []proto.ConfigRecord
	blobs       map[proto.SyncBlobID][]byte
	pushed      []proto.SyncBlob
	nodes       map[proto.MessageIndexNodeID]proto.MessageIndexNode
	root        proto.MessageIndexNode
	hasRoot     bool
	unavailable bool
}

func newTestSyncSource() *testSyncSource {
	configRecord, err := proto.BuildConfigRecord(1, []byte{0x07})
	if err != nil {
		panic(err)
	}
	return &testSyncSource{
		configs: []proto.ConfigRecord{configRecord},
		blobs:   make(map[proto.SyncBlobID][]byte),
		nodes:   make(map[proto.MessageIndexNodeID]proto.MessageIndexNode),
	}
}

func (s *testSyncSource) setRootNode(node proto.MessageIndexNode) {
	s.root = node
	s.hasRoot = true
	s.nodes[node.Hash()] = node
}

func (s *testSyncSource) GetConfigs(context.Context) ([]proto.ConfigRecord, error) {
	if err := s.checkUnavailable(); err != nil {
		return nil, err
	}
	out := make([]proto.ConfigRecord, 0, len(s.configs))
	for _, config := range s.configs {
		out = append(out, config.Clone())
	}
	return out, nil
}

func (s *testSyncSource) GetSyncBlobs(_ context.Context, ids []proto.SyncBlobID) ([]*proto.SyncBlob, error) {
	if err := s.checkUnavailable(); err != nil {
		return nil, err
	}
	out := make([]*proto.SyncBlob, len(ids))
	for idx, id := range ids {
		payload, ok := s.blobs[id]
		if !ok {
			continue
		}
		out[idx] = &proto.SyncBlob{ID: id, Payload: append([]byte(nil), payload...)}
	}
	return out, nil
}

func (s *testSyncSource) GetMessageIndexRoot(context.Context) (*proto.MessageIndexNode, error) {
	if err := s.checkUnavailable(); err != nil {
		return nil, err
	}
	if !s.hasRoot {
		return nil, nil
	}
	root := s.root
	return &root, nil
}

func (s *testSyncSource) GetMessageIndexNode(_ context.Context, id proto.MessageIndexNodeID) (*proto.MessageIndexNode, error) {
	if err := s.checkUnavailable(); err != nil {
		return nil, err
	}
	node, ok := s.nodes[id]
	if !ok {
		return nil, nil
	}
	copyNode := node
	return &copyNode, nil
}

func (s *testSyncSource) Push(ctx context.Context, blob proto.SyncBlob) error {
	if err := s.checkUnavailable(); err != nil {
		return err
	}
	s.pushed = append(s.pushed, proto.SyncBlob{
		ID:      blob.ID,
		Payload: append([]byte(nil), blob.Payload...),
	})
	return nil
}

func (s *testSyncSource) checkUnavailable() error {
	if s.unavailable {
		return fmt.Errorf("%w", proto.ErrSyncSourceUnavailable)
	}
	return nil
}
