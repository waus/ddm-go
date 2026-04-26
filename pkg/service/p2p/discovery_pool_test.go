package p2p

import (
	"crypto/rand"
	"strconv"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestDiscoveryPeerPoolAddressesPreferDirect(t *testing.T) {
	pool := newDiscoveryPeerPool(4)
	peerID := mustPeerID(t)
	relayID := mustPeerID(t)
	directAddr := ma.StringCast("/ip4/203.0.113.10/tcp/4101")
	relayAddr := ma.StringCast("/ip4/203.0.113.11/tcp/4101/p2p/" + relayID.String() + "/p2p-circuit")
	pool.upsert(peer.AddrInfo{ID: peerID, Addrs: []ma.Multiaddr{relayAddr, directAddr}}, time.Now().UTC())
	pool.markHealthy(peerID, directAddr, time.Now().UTC())

	addrs := pool.addresses()
	if len(addrs) != 1 {
		t.Fatalf("discovery peers len = %d, want 1", len(addrs))
	}
	want, err := peerAddrWithID(peerID, directAddr)
	if err != nil {
		t.Fatalf("build expected addr: %v", err)
	}
	if addrs[0] != want {
		t.Fatalf("discovery peer addr = %q, want %q", addrs[0], want)
	}
}

func TestDiscoveryPeerPoolEvictsOldestPeerWhenFull(t *testing.T) {
	pool := newDiscoveryPeerPool(2)
	now := time.Now().UTC()
	peerID1 := mustPeerID(t)
	peerID2 := mustPeerID(t)
	peerID3 := mustPeerID(t)

	pool.upsert(peer.AddrInfo{ID: peerID1, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.1/tcp/4001")}}, now)
	pool.upsert(peer.AddrInfo{ID: peerID2, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.2/tcp/4001")}}, now.Add(1*time.Second))
	pool.upsert(peer.AddrInfo{ID: peerID3, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/203.0.113.3/tcp/4001")}}, now.Add(2*time.Second))

	if got := pool.size(); got != 2 {
		t.Fatalf("pool size = %d, want 2", got)
	}
	snapshot := pool.snapshotForPing()
	if containsPeerInfo(snapshot, peerID1) {
		t.Fatalf("expected oldest peer %s to be evicted, snapshot=%v", peerID1, snapshot)
	}
	if !containsPeerInfo(snapshot, peerID2) || !containsPeerInfo(snapshot, peerID3) {
		t.Fatalf("expected peer ids %s and %s to remain, snapshot=%v", peerID2, peerID3, snapshot)
	}
}

func TestDiscoveryPeerPoolMarkHealthyPrefersSuccessfulPingAddr(t *testing.T) {
	pool := newDiscoveryPeerPool(2)
	peerID := mustPeerID(t)
	relayID := mustPeerID(t)
	relayAddr := ma.StringCast("/ip4/203.0.113.11/tcp/4101/p2p/" + relayID.String() + "/p2p-circuit")
	directAddr := ma.StringCast("/ip4/203.0.113.12/tcp/4101")
	pool.upsert(peer.AddrInfo{ID: peerID, Addrs: []ma.Multiaddr{relayAddr}}, time.Now().UTC())
	pool.markHealthy(peerID, directAddr, time.Now().UTC())

	addrs := pool.addresses()
	if len(addrs) != 1 {
		t.Fatalf("discovery peers len = %d, want 1", len(addrs))
	}
	want, err := peerAddrWithID(peerID, directAddr)
	if err != nil {
		t.Fatalf("build expected addr: %v", err)
	}
	if addrs[0] != want {
		t.Fatalf("successful ping addr = %q, want %q", addrs[0], want)
	}
}

func TestDiscoveryPeerPoolCapsAddressesPerPeer(t *testing.T) {
	pool := newDiscoveryPeerPool(2)
	peerID := mustPeerID(t)
	addrs := make([]ma.Multiaddr, 0, discoveryPeerMaxAddrsPerPeer+8)
	for idx := 0; idx < discoveryPeerMaxAddrsPerPeer+8; idx++ {
		addrs = append(addrs, ma.StringCast("/ip4/203.0.113."+strconv.Itoa(idx+1)+"/tcp/4101"))
	}
	pool.upsert(peer.AddrInfo{ID: peerID, Addrs: addrs}, time.Now().UTC())

	snapshot := pool.snapshotForPing()
	if len(snapshot) != 1 {
		t.Fatalf("snapshot size = %d, want 1", len(snapshot))
	}
	if got := len(snapshot[0].Addrs); got != discoveryPeerMaxAddrsPerPeer {
		t.Fatalf("peer addrs len = %d, want %d", got, discoveryPeerMaxAddrsPerPeer)
	}
}

func TestFilterPublicDiscoveryAddrsRejectsPrivateLoopbackAndDNS(t *testing.T) {
	addrs := []ma.Multiaddr{
		ma.StringCast("/ip4/127.0.0.1/tcp/4001"),
		ma.StringCast("/ip4/10.0.0.7/tcp/4001"),
		ma.StringCast("/ip4/8.8.8.8/tcp/4001"),
		ma.StringCast("/dns4/localhost/tcp/4001"),
		ma.StringCast("/dns4/example.com/tcp/4001"),
	}
	filtered := filterPublicDiscoveryAddrs(addrs)
	if containsMultiaddr(filtered, "/ip4/127.0.0.1/tcp/4001") {
		t.Fatalf("loopback addr must be filtered out: %v", filtered)
	}
	if containsMultiaddr(filtered, "/ip4/10.0.0.7/tcp/4001") {
		t.Fatalf("private addr must be filtered out: %v", filtered)
	}
	if containsMultiaddr(filtered, "/dns4/localhost/tcp/4001") {
		t.Fatalf("localhost dns addr must be filtered out: %v", filtered)
	}
	if !containsMultiaddr(filtered, "/ip4/8.8.8.8/tcp/4001") {
		t.Fatalf("public ipv4 addr must remain: %v", filtered)
	}
	if containsMultiaddr(filtered, "/dns4/example.com/tcp/4001") {
		t.Fatalf("dns addr must be filtered out to avoid private-network bypass: %v", filtered)
	}
}

func TestFilterDiscoveryCandidateAddrsKeepsLocalIPAddresses(t *testing.T) {
	addrs := []ma.Multiaddr{
		ma.StringCast("/ip4/127.0.0.1/tcp/4001"),
		ma.StringCast("/ip4/192.168.1.20/tcp/4001"),
		ma.StringCast("/ip4/8.8.8.8/tcp/4001"),
		ma.StringCast("/dns4/localhost/tcp/4001"),
		ma.StringCast("/dns4/example.com/tcp/4001"),
		ma.StringCast("/ip4/0.0.0.0/tcp/4001"),
	}
	filtered := filterDiscoveryCandidateAddrs(addrs)
	for _, want := range []string{
		"/ip4/127.0.0.1/tcp/4001",
		"/ip4/192.168.1.20/tcp/4001",
		"/ip4/8.8.8.8/tcp/4001",
	} {
		if !containsMultiaddr(filtered, want) {
			t.Fatalf("expected discovery candidate addr %q in %v", want, filtered)
		}
	}
	for _, denied := range []string{
		"/dns4/localhost/tcp/4001",
		"/dns4/example.com/tcp/4001",
		"/ip4/0.0.0.0/tcp/4001",
	} {
		if containsMultiaddr(filtered, denied) {
			t.Fatalf("expected discovery candidate addr %q to be filtered out: %v", denied, filtered)
		}
	}
}

func containsPeerInfo(items []peer.AddrInfo, id peer.ID) bool {
	for _, item := range items {
		if item.ID == id {
			return true
		}
	}
	return false
}

func containsMultiaddr(items []ma.Multiaddr, target string) bool {
	for _, item := range items {
		if item.String() == target {
			return true
		}
	}
	return false
}

func mustPeerID(t *testing.T) peer.ID {
	t.Helper()
	privateKey, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatalf("generate peer private key: %v", err)
	}
	id, err := peer.IDFromPrivateKey(privateKey)
	if err != nil {
		t.Fatalf("derive peer id: %v", err)
	}
	return id
}
