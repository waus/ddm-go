package p2p

import (
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

type discoveredPeer struct {
	id           peer.ID
	addrs        []ma.Multiaddr
	lastSeenAt   time.Time
	lastPingAt   time.Time
	lastPingAddr ma.Multiaddr
}

type discoveryPeerPool struct {
	mu       sync.RWMutex
	peers    map[peer.ID]*discoveredPeer
	capacity int
}

func newDiscoveryPeerPool(capacity int) *discoveryPeerPool {
	if capacity <= 0 {
		panic("discovery peer pool capacity must be positive")
	}
	return &discoveryPeerPool{
		peers:    make(map[peer.ID]*discoveredPeer, capacity),
		capacity: capacity,
	}
}

func (p *discoveryPeerPool) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	clear(p.peers)
}

func (p *discoveryPeerPool) size() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.peers)
}

func (p *discoveryPeerPool) alive() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	alive := 0
	for _, peer := range p.peers {
		if time.Since(peer.lastSeenAt) < peerDiscoverySlowPollInterval*2 {
			alive++
		}
	}
	return alive
}

func (p *discoveryPeerPool) upsert(info peer.AddrInfo, now time.Time) {
	if info.ID == "" || len(info.Addrs) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if existing := p.peers[info.ID]; existing != nil {
		oldAddrCount := len(existing.addrs)
		existing.addrs = mergeUniqueAddrs(existing.addrs, info.Addrs)
		existing.lastSeenAt = now
		if existing.lastPingAddr != nil {
			existing.addrs = mergeUniqueAddrs(existing.addrs, []ma.Multiaddr{existing.lastPingAddr})
		}
		slog.Debug(
			"p2p discovery peer pool updated peer",
			"peer_id", info.ID.String(),
			"old_addr_count", oldAddrCount,
			"addr_count", len(existing.addrs),
			"last_ping_addr", multiaddrString(existing.lastPingAddr),
			"peer_count", len(p.peers),
		)
		return
	}

	if len(p.peers) >= p.capacity {
		p.evictOldestLocked()
	}

	p.peers[info.ID] = &discoveredPeer{
		id:         info.ID,
		addrs:      mergeUniqueAddrs(nil, info.Addrs),
		lastSeenAt: now,
	}
	slog.Debug(
		"p2p discovery peer pool added peer",
		"peer_id", info.ID.String(),
		"addr_count", len(p.peers[info.ID].addrs),
		"peer_count", len(p.peers),
	)
}

func (p *discoveryPeerPool) evictOldestLocked() {
	if len(p.peers) == 0 {
		return
	}
	var (
		evictID    peer.ID
		evictSet   bool
		evictFresh time.Time
	)
	for id, item := range p.peers {
		fresh := item.lastSeenAt
		if item.lastPingAt.After(fresh) {
			fresh = item.lastPingAt
		}
		if !evictSet || fresh.Before(evictFresh) || (fresh.Equal(evictFresh) && id.String() < evictID.String()) {
			evictID = id
			evictFresh = fresh
			evictSet = true
		}
	}
	if evictSet {
		delete(p.peers, evictID)
	}
}

func (p *discoveryPeerPool) markHealthy(id peer.ID, preferredAddr ma.Multiaddr, now time.Time) {
	if id == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	item := p.peers[id]
	if item == nil {
		return
	}
	item.lastPingAt = now
	if preferredAddr != nil {
		item.lastPingAddr = preferredAddr
		item.addrs = mergeUniqueAddrs(item.addrs, []ma.Multiaddr{preferredAddr})
	}
	slog.Debug(
		"p2p discovery peer pool marked peer healthy",
		"peer_id", id.String(),
		"preferred_addr", multiaddrString(preferredAddr),
		"addr_count", len(item.addrs),
		"last_ping_at", item.lastPingAt,
	)
}

func (p *discoveryPeerPool) remove(id peer.ID) {
	if id == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.peers, id)
}

func (p *discoveryPeerPool) snapshotForPing() []peer.AddrInfo {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]peer.AddrInfo, 0, len(p.peers))
	for id, item := range p.peers {
		if len(item.addrs) == 0 {
			continue
		}
		out = append(out, peer.AddrInfo{ID: id, Addrs: append([]ma.Multiaddr(nil), item.addrs...)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.String() < out[j].ID.String() })
	return out
}

func (p *discoveryPeerPool) addresses() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]string, 0, len(p.peers))
	for id, item := range p.peers {
		selected := item.lastPingAddr
		if selected == nil {
			continue
		}
		addr, err := peerAddrWithID(id, selected)
		if err != nil {
			continue
		}
		out = append(out, addr)
	}
	sort.Strings(out)
	slog.Debug("p2p discovery peer pool addresses exported", "addr_count", len(out), "peer_count", len(p.peers))
	return out
}

func multiaddrString(addr ma.Multiaddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

func multiaddrStrings(addrs []ma.Multiaddr) []string {
	if len(addrs) == 0 {
		return nil
	}
	out := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		out = append(out, addr.String())
	}
	return out
}

func mergeUniqueAddrs(base []ma.Multiaddr, extra []ma.Multiaddr) []ma.Multiaddr {
	if len(base) == 0 && len(extra) == 0 {
		return nil
	}
	uniq := make(map[string]ma.Multiaddr, len(base)+len(extra))
	for _, addr := range base {
		if addr == nil {
			continue
		}
		uniq[addr.String()] = addr
	}
	for _, addr := range extra {
		if addr == nil {
			continue
		}
		uniq[addr.String()] = addr
	}
	keys := make([]string, 0, len(uniq))
	for key := range uniq {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]ma.Multiaddr, 0, len(keys))
	for _, key := range keys {
		out = append(out, uniq[key])
	}
	sort.Slice(out, func(i, j int) bool {
		leftRelay := isRelayAddr(out[i])
		rightRelay := isRelayAddr(out[j])
		if leftRelay != rightRelay {
			return !leftRelay
		}
		return out[i].String() < out[j].String()
	})
	if len(out) > discoveryPeerMaxAddrsPerPeer {
		out = out[:discoveryPeerMaxAddrsPerPeer]
	}
	return out
}

func selectPreferredAddr(addrs []ma.Multiaddr) ma.Multiaddr {
	if len(addrs) == 0 {
		return nil
	}
	var relayAddr ma.Multiaddr
	for _, addr := range addrs {
		if addr == nil {
			continue
		}
		if !isRelayAddr(addr) {
			return addr
		}
		if relayAddr == nil {
			relayAddr = addr
		}
	}
	return relayAddr
}

func isRelayAddr(addr ma.Multiaddr) bool {
	if addr == nil {
		return false
	}
	_, err := addr.ValueForProtocol(ma.P_CIRCUIT)
	return err == nil
}

func peerAddrWithID(id peer.ID, addr ma.Multiaddr) (string, error) {
	suffix, err := ma.NewMultiaddr("/p2p/" + id.String())
	if err != nil {
		return "", err
	}
	return addr.Encapsulate(suffix).String(), nil
}
