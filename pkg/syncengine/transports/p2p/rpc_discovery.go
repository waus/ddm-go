package p2p

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"sort"
	"strings"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	ma "github.com/multiformats/go-multiaddr"
	mh "github.com/multiformats/go-multihash"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func (s *Server) peerDiscovery(ctx context.Context) ([]peer.AddrInfo, error) {
	return s.findProviders(ctx, peerDiscoveryKey)
}
func (s *Server) findProviders(ctx context.Context, namespace string) ([]peer.AddrInfo, error) {
	s.mu.Lock()
	h := s.host
	disco := s.disco
	s.mu.Unlock()
	if h == nil {
		return nil, fmt.Errorf("libp2p host is not running")
	}
	if disco == nil {
		return nil, fmt.Errorf("peer discovery is not initialized")
	}
	logger := slog.With("component", "sync_source_p2p", "local_peer_id", h.ID().String(), "discovery_key", peerDiscoveryKey)

	discoveryCtx, cancel := context.WithTimeout(ctx, peerDiscoveryRequestTimeout)
	defer cancel()
	peers, err := disco.FindPeers(discoveryCtx, namespace)
	if err != nil {
		p2pDHTFindPeersMetric.WithLabelValues("error").Inc()
		logger.Debug("libp2p peer discovery find peers failed", "error", err)
		return nil, fmt.Errorf("find peers: %w", err)
	}

	byID := make(map[peer.ID][]ma.Multiaddr)
	discoveredAddrs := 0
	rawPeers := 0
	for info := range peers {
		rawPeers++
		if info.ID == "" {
			logger.Debug("libp2p peer discovery peer skipped", "reason", "empty_peer_id", "addr_count", len(info.Addrs))
			continue
		}
		if info.ID == h.ID() {
			logger.Debug("libp2p peer discovery peer skipped", "peer_id", info.ID.String(), "reason", "self", "addr_count", len(info.Addrs))
			continue
		}
		if len(info.Addrs) == 0 {
			logger.Debug("libp2p peer discovery peer skipped", "peer_id", info.ID.String(), "reason", "no_addresses")
			continue
		}
		filteredAddrs := filterDiscoveryCandidateAddrs(info.Addrs)
		if len(filteredAddrs) == 0 {
			logger.Debug(
				"libp2p peer discovery peer skipped",
				"peer_id", info.ID.String(),
				"reason", "no_eligible_addresses",
				"raw_addrs", multiaddrStrings(info.Addrs),
			)
			continue
		}
		merged := mergeUniqueAddrs(byID[info.ID], filteredAddrs)
		byID[info.ID] = merged
		logger.Debug(
			"libp2p peer discovery peer accepted",
			"peer_id", info.ID.String(),
			"raw_addr_count", len(info.Addrs),
			"filtered_addrs", multiaddrStrings(filteredAddrs),
			"merged_addr_count", len(merged),
		)
	}
	out := make([]peer.AddrInfo, 0, len(byID))
	for peerID, addrs := range byID {
		if len(addrs) == 0 {
			continue
		}
		discoveredAddrs += len(addrs)
		out = append(out, peer.AddrInfo{
			ID:    peerID,
			Addrs: addrs,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID.String() < out[j].ID.String()
	})
	p2pDHTFindPeersMetric.WithLabelValues("ok").Inc()
	p2pDHTDiscoveredAddressesMetric.Set(float64(discoveredAddrs))
	logger.Debug(
		"libp2p peer discovery find peers completed",
		"raw_peer_count", rawPeers,
		"peer_count", len(out),
		"addr_count", discoveredAddrs,
	)
	return out, nil
}

func (s *Server) advertisePeerDiscovery(ctx context.Context) error {
	s.mu.Lock()
	kad := s.dht
	s.mu.Unlock()
	if kad == nil {
		return fmt.Errorf("dht is not initialized")
	}
	discoveryCID, err := discoveryNamespaceCID(peerDiscoveryKey)
	if err != nil {
		return fmt.Errorf("build discovery cid: %w", err)
	}
	if err := kad.Provide(ctx, discoveryCID, true); err != nil {
		p2pDHTAdvertiseMetric.WithLabelValues("error").Inc()
		return fmt.Errorf("advertise key: %w", err)
	}
	state, err := proto.ReadSyncState(ctx, s.source)
	if err != nil {
		return err
	}
	for _, prefix := range state.Coverage {
		key, err := discoveryNamespaceCID(hashDiscoveryNamespace(ShardDiscoveryNamespace + string(prefix)))
		if err != nil {
			return err
		}
		if err = kad.Provide(ctx, key, true); err != nil {
			return err
		}
	}
	p2pDHTAdvertiseMetric.WithLabelValues("ok").Inc()
	return nil
}

func discoveryNamespaceCID(namespace string) (cid.Cid, error) {
	hash, err := mh.Sum([]byte(namespace), mh.SHA2_256, -1)
	if err != nil {
		return cid.Undef, err
	}
	return cid.NewCidV1(cid.Raw, hash), nil
}

func (s *Server) advertisePeerDiscoveryOnce(ctx context.Context, logger *slog.Logger) {
	advertiseCtx, cancel := context.WithTimeout(ctx, peerDiscoveryAdvertiseTimeout)
	defer cancel()
	if err := s.advertisePeerDiscovery(advertiseCtx); err != nil {
		logger.Warn(
			"libp2p peer discovery advertise failed",
			"key",
			peerDiscoveryKey,
			"error",
			err,
			"ctx_err",
			ctx.Err(),
			"advertise_ctx_err",
			advertiseCtx.Err(),
		)
		return
	}
	logger.Info("libp2p peer discovery advertise key published", "key", peerDiscoveryKey)
}

func (s *Server) runPeerDiscoveryManager(ctx context.Context, logger *slog.Logger) {
	fastPollTicker := time.NewTicker(peerDiscoveryFastPollInterval)
	defer fastPollTicker.Stop()
	slowPollTicker := time.NewTicker(peerDiscoverySlowPollInterval)
	defer slowPollTicker.Stop()
	pingTicker := time.NewTicker(peerDiscoveryPingInterval)
	defer pingTicker.Stop()
	advertiseTicker := time.NewTicker(peerDiscoveryAdvertiseRetryInterval)
	defer advertiseTicker.Stop()

	s.updateDHTRoutingTableMetric()
	s.refreshDiscoveredPeers(ctx, logger)
	if s.discovered.size() > 0 {
		s.pingDiscoveredPeers(ctx)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-advertiseTicker.C:
			s.updateDHTRoutingTableMetric()
			advertiseCtx, cancel := context.WithTimeout(ctx, peerDiscoveryAdvertiseTimeout)
			if err := s.advertisePeerDiscovery(advertiseCtx); err != nil {
				logger.Warn(
					"libp2p peer discovery advertise retry failed",
					"key",
					peerDiscoveryKey,
					"error",
					err,
					"ctx_err",
					ctx.Err(),
					"advertise_ctx_err",
					advertiseCtx.Err(),
				)
			} else {
				logger.Info("libp2p peer discovery advertise retry published", "key", peerDiscoveryKey)
				advertiseTicker.Reset(peerDiscoveryAdvertiseRetryInterval * 2)
			}
			cancel()
		case <-fastPollTicker.C:
			if s.discovered.alive() > 0 {
				continue
			}
			s.updateDHTRoutingTableMetric()
			s.refreshDiscoveredPeers(ctx, logger)
			if s.discovered.size() > 0 {
				s.pingDiscoveredPeers(ctx)
			}
		case <-slowPollTicker.C:
			poolSize := s.discovered.size()
			if poolSize == 0 {
				continue
			}
			s.updateDHTRoutingTableMetric()
			s.refreshDiscoveredPeers(ctx, logger)
		case <-pingTicker.C:
			s.pingDiscoveredPeers(ctx)
		}
	}
}

func (s *Server) refreshDiscoveredPeers(ctx context.Context, logger *slog.Logger) {
	peers, err := s.peerDiscovery(ctx)
	if err != nil {
		logger.Info("libp2p peer discovery poll failed", "error", err)
		return
	}

	s.mu.Lock()
	h := s.host
	s.mu.Unlock()

	now := time.Now().UTC()
	for _, info := range peers {
		if h != nil {
			h.Peerstore().AddAddrs(info.ID, info.Addrs, peerstore.TempAddrTTL)
		}
		s.discovered.upsert(info, now)
	}
	p2pDiscoveryPoolPeersMetric.Set(float64(s.discovered.size()))
	logger.Debug("libp2p peer discovery refresh completed", "peer_count", len(peers), "pool_peer_count", s.discovered.size())
}

func (s *Server) pingDiscoveredPeers(ctx context.Context) {
	s.mu.Lock()
	h := s.host
	pinger := s.pinger
	s.mu.Unlock()
	if h == nil || pinger == nil {
		p2pDiscoveryPoolPeersMetric.Set(float64(s.discovered.size()))
		return
	}

	snapshot := s.discovered.snapshotForPing()
	logger := slog.With("component", "sync_source_p2p", "local_peer_id", h.ID().String())
	for _, info := range snapshot {
		if ctx.Err() != nil {
			return
		}
		logger.Debug("libp2p discovered peer ping started", "peer_id", info.ID.String(), "addrs", multiaddrStrings(info.Addrs))
		pingCtx, cancel := context.WithTimeout(ctx, peerDiscoveryPingTimeout)
		bestAddr, err := pingPeer(pingCtx, h, pinger, info)
		cancel()
		if err != nil {
			logger.Debug("libp2p discovered peer ping failed", "peer_id", info.ID.String(), "error", err)
			s.discovered.remove(info.ID)
			continue
		}
		s.discovered.markHealthy(info.ID, bestAddr, time.Now().UTC())
		logger.Debug("libp2p discovered peer ping succeeded", "peer_id", info.ID.String(), "best_addr", multiaddrString(bestAddr))
	}
	p2pDiscoveryPoolPeersMetric.Set(float64(s.discovered.size()))
}

func pingPeer(ctx context.Context, h host.Host, pinger *ping.PingService, info peer.AddrInfo) (ma.Multiaddr, error) {
	logger := slog.With("component", "sync_source_p2p", "local_peer_id", h.ID().String(), "peer_id", info.ID.String())
	filteredAddrs := filterDiscoveryCandidateAddrs(info.Addrs)
	if len(filteredAddrs) == 0 {
		logger.Debug("libp2p peer ping skipped", "reason", "no_eligible_addresses", "raw_addrs", multiaddrStrings(info.Addrs))
		return nil, fmt.Errorf("peer %s has no eligible discovery addresses", info.ID)
	}
	filteredInfo := peer.AddrInfo{
		ID:    info.ID,
		Addrs: filteredAddrs,
	}
	logger.Debug("libp2p peer ping connecting", "addrs", multiaddrStrings(filteredAddrs), "timeout", peerDiscoveryPingTimeout)
	h.Peerstore().AddAddrs(filteredInfo.ID, filteredInfo.Addrs, peerstore.TempAddrTTL)
	if err := h.Connect(ctx, filteredInfo); err != nil {
		logger.Debug("libp2p peer ping connect failed", "error", err)
		return nil, fmt.Errorf("connect peer %s: %w", info.ID, err)
	}
	results := pinger.Ping(ctx, info.ID)
	select {
	case result := <-results:
		if result.Error != nil {
			logger.Debug("libp2p peer ping failed", "error", result.Error)
			return nil, fmt.Errorf("ping peer %s: %w", info.ID, result.Error)
		}
		logger.Debug("libp2p peer ping response received", "rtt", result.RTT)
	case <-ctx.Done():
		logger.Debug("libp2p peer ping timed out", "error", ctx.Err())
		return nil, fmt.Errorf("ping peer %s: %w", info.ID, ctx.Err())
	}
	if addr := selectConnAddr(h.Network().ConnsToPeer(info.ID)); addr != nil {
		logger.Debug("libp2p peer ping selected connected address", "addr", multiaddrString(addr))
		return addr, nil
	}
	if addr := selectPreferredAddr(h.Peerstore().Addrs(info.ID)); addr != nil {
		logger.Debug("libp2p peer ping selected peerstore address", "addr", multiaddrString(addr))
		return addr, nil
	}
	addr := selectPreferredAddr(filteredAddrs)
	if addr == nil {
		logger.Debug("libp2p peer ping address selection failed")
		return nil, fmt.Errorf("peer %s has no routable addresses", info.ID)
	}
	logger.Debug("libp2p peer ping selected filtered address", "addr", multiaddrString(addr))
	return addr, nil
}

func selectConnAddr(conns []network.Conn) ma.Multiaddr {
	var relayAddr ma.Multiaddr
	for _, conn := range conns {
		remoteAddr := conn.RemoteMultiaddr()
		if remoteAddr == nil {
			continue
		}
		if !isRelayAddr(remoteAddr) {
			return remoteAddr
		}
		if relayAddr == nil {
			relayAddr = remoteAddr
		}
	}
	return relayAddr
}

func filterDiscoveryCandidateAddrs(addrs []ma.Multiaddr) []ma.Multiaddr {
	filtered := make([]ma.Multiaddr, 0, len(addrs))
	for _, addr := range addrs {
		if !isPublicDiscoveryAddr(addr) && !isLocalDiscoveryAddr(addr) {
			continue
		}
		filtered = append(filtered, addr)
	}
	return mergeUniqueAddrs(nil, filtered)
}

func isPublicDiscoveryAddr(addr ma.Multiaddr) bool {
	if addr == nil {
		return false
	}
	if host, ok := multiaddrHostValue(addr); ok {
		return isPublicDiscoveryHost(host)
	}
	return false
}

func isLocalDiscoveryAddr(addr ma.Multiaddr) bool {
	if addr == nil {
		return false
	}
	host, ok := multiaddrHostValue(addr)
	if !ok {
		return false
	}
	host = strings.TrimSpace(strings.ToLower(host))
	if host == "" {
		return false
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return isLocalDiscoveryIP(ip)
}

func multiaddrHostValue(addr ma.Multiaddr) (string, bool) {
	for _, protocol := range []int{
		ma.P_IP4,
		ma.P_IP6,
		ma.P_DNS4,
		ma.P_DNS6,
		ma.P_DNSADDR,
		ma.P_DNS,
	} {
		value, err := addr.ValueForProtocol(protocol)
		if err != nil {
			continue
		}
		return value, true
	}
	return "", false
}

func isPublicDiscoveryHost(host string) bool {
	host = strings.TrimSpace(strings.ToLower(host))
	if host == "" {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return isPublicDiscoveryIP(ip)
	}
	return false
}

func isPublicDiscoveryIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	ipAddr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	ipAddr = ipAddr.Unmap()
	for _, denied := range discoveryDeniedRanges {
		if denied.Contains(ipAddr) {
			return false
		}
	}
	return ipAddr.IsGlobalUnicast()
}

func isLocalDiscoveryIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	ipAddr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	ipAddr = ipAddr.Unmap()
	return ipAddr.IsLoopback() || ipAddr.IsPrivate()
}

func (s *Server) FindShardPeers(ctx context.Context, stream proto.StreamID) ([]model.Source, error) {
	ctx, cancel := context.WithTimeout(ctx, ShardDiscoveryTimeout)
	defer cancel()
	type result struct {
		peers []peer.AddrInfo
		err   error
	}
	results := make(chan result, 9)
	for depth := 0; depth <= 8; depth++ {
		go func(depth int) {
			peers, err := s.findProviders(ctx, hashDiscoveryNamespace(ShardDiscoveryNamespace+stream.Hex()[:depth]))
			results <- result{peers, err}
		}(depth)
	}
	seen := map[peer.ID]bool{}
	var out []model.Source
	var lastErr error
	for range 9 {
		r := <-results
		if r.err != nil {
			lastErr = r.err
		}
		for _, info := range r.peers {
			if seen[info.ID] {
				continue
			}
			seen[info.ID] = true
			addrs, err := peer.AddrInfoToP2pAddrs(&info)
			if err != nil || len(addrs) == 0 {
				continue
			}
			client, err := s.newP2PClient(addrs[0].String())
			if err != nil {
				continue
			}
			out = append(out, client)
		}
	}
	if len(out) > 0 {
		return out, nil
	}
	return out, lastErr
}
