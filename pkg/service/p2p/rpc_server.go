package p2p

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"strings"

	"github.com/waus/ddm-go/pkg/model"

	"github.com/waus/ddm-go/pkg/proto"

	"github.com/libp2p/go-libp2p"
	kaddht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/discovery"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	routingdiscovery "github.com/libp2p/go-libp2p/p2p/discovery/routing"
	relayv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
)

func newServer(source proto.Source, store identityStore, publicRelay bool) *Server {
	if store == nil {
		panic("store is nil")
	}
	return &Server{
		source:      source,
		store:       store,
		publicRelay: publicRelay,
		discovered:  newDiscoveryPeerPool(discoveryPeerPoolCapacity),
	}
}

func NewListenServer(store identityStore, rawListenAddrs string, publicRelay bool) *Server {
	server := newServer(nil, store, publicRelay)
	server.listenAddrs = splitAndTrim(rawListenAddrs)
	return server
}

func (s *Server) Start(ctx context.Context, source proto.Source) error {
	if source == nil {
		return fmt.Errorf("p2p sync source must not be nil")
	}
	s.source = source
	go func() {
		if err := s.Run(ctx, s.listenAddrs); err != nil {
			slog.Error("p2p server stopped with error", "error", err)
		}
	}()
	return nil
}

func (s *Server) Stop(context.Context) {
	s.stop()
}

func (s *Server) ProtocolName() string {
	return ProtocolName
}

func (s *Server) Flags() model.ServerFlags {
	return model.ServerFlagsDiscovery
}

func (s *Server) PeerMatch(id string) bool {
	_, _, err := parseSyncSourceUpstream(id)
	return err == nil
}

func (s *Server) CreatePeerSource(_ context.Context, id string) (model.Source, error) {
	return s.newP2PClient(id)
}

func (s *Server) Run(ctx context.Context, rawListenAddrs []string) error {
	identity, err := s.loadOrCreateIdentity(ctx)
	if err != nil {
		return err
	}
	listenAddrs := normalizeListenAddrs(rawListenAddrs)

	options := []libp2p.Option{
		libp2p.EnableRelay(),
		libp2p.NATPortMap(),
		libp2p.EnableAutoNATv2(),
		libp2p.EnableHolePunching(),
		libp2p.Identity(identity),
	}
	staticRelays, err := parsePeerAddrs(defaultStaticRelayAddrs, "auto-relay static")
	if err != nil {
		return err
	}
	options = append(options, libp2p.EnableAutoRelayWithStaticRelays(staticRelays))
	if s.publicRelay {
		options = append(options, libp2p.EnableRelayService(relayv2.WithResources(publicRelayResources())))
	}
	if shouldCheckDefaultListenAddr(listenAddrs) {
		inUse, checkErr := listenAddrInUse(DefaultListenAddr)
		if checkErr != nil {
			slog.Debug(
				"libp2p default listen address availability check failed",
				"component", "sync_source_p2p",
				"addr", DefaultListenAddr,
				"error", checkErr,
			)
		} else if inUse {
			slog.Warn(
				"libp2p default listen address already in use, using random port",
				"addr", DefaultListenAddr,
				"fallback_addr", randomListenAddr,
			)
			listenAddrs = []string{randomListenAddr}
		}
	}
	h, err := libp2p.New(append([]libp2p.Option{libp2p.ListenAddrStrings(listenAddrs...)}, options...)...)
	if err != nil && shouldRetryWithRandomListenAddr(listenAddrs, err) {
		slog.Warn(
			"libp2p default listen address unavailable, retrying with random port",
			"addr",
			DefaultListenAddr,
			"error",
			err,
		)
		listenAddrs = []string{randomListenAddr}
		h, err = libp2p.New(append([]libp2p.Option{libp2p.ListenAddrStrings(listenAddrs...)}, options...)...)
	}
	if err != nil {
		return fmt.Errorf("create libp2p host: %w", err)
	}
	h.SetStreamHandler(ProtocolID, s.handleStream)
	connNotifiee := registerConnectionMetrics(h)
	defer h.Network().StopNotify(connNotifiee)
	if s.publicRelay {
		p2pPublicRelayEnabledMetric.Set(1)
	} else {
		p2pPublicRelayEnabledMetric.Set(0)
	}

	runCtx, cancel := context.WithCancel(ctx)
	if err := s.attachHost(h, cancel); err != nil {
		_ = h.Close()
		cancel()
		return err
	}
	kad, err := kaddht.New(runCtx, h)
	if err != nil {
		s.detachHost(h)
		_ = h.Close()
		cancel()
		return fmt.Errorf("create dht: %w", err)
	}
	s.attachDHT(kad)
	logger := slog.With("component", "sync_source_p2p", "peer_id", h.ID().String(), "protocol_id", string(ProtocolID))
	if s.publicRelay {
		logger.Info("libp2p public relay service enabled")
	}
	p2pBootstrapPeersMetric.WithLabelValues("total").Set(float64(len(staticRelays)))
	connectedBootstraps := connectBootstrapPeers(runCtx, h, staticRelays)
	p2pBootstrapPeersMetric.WithLabelValues("connected").Set(float64(connectedBootstraps))
	logger.Info(
		"libp2p dht bootstrap peer connect summary",
		"connected",
		connectedBootstraps,
		"total",
		len(staticRelays),
	)
	if err := kad.Bootstrap(runCtx); err != nil {
		s.detachHost(h)
		_ = h.Close()
		cancel()
		return fmt.Errorf("bootstrap dht: %w", err)
	}
	s.updateDHTRoutingTableMetric()
	routingDiscovery := routingdiscovery.NewRoutingDiscovery(kad)
	s.attachDiscovery(routingDiscovery)
	serverAddrs := fullP2PAddrs(h)
	for _, addr := range serverAddrs {
		logger.Info("libp2p server address", "addr", addr)
	}
	p2pRelaySelfAddressesMetric.Set(float64(countRelayCircuitAddrs(serverAddrs)))
	go s.runPeerDiscoveryManager(runCtx, logger)
	go s.advertisePeerDiscoveryOnce(runCtx, logger)
	logger.Info("libp2p server started")

	<-runCtx.Done()
	closeErr := h.Close()
	s.detachHost(h)
	if closeErr != nil {
		return fmt.Errorf("close libp2p host: %w", closeErr)
	}
	logger.Info("libp2p server stopped")
	return nil
}

func (s *Server) stop() {
	s.mu.Lock()
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func splitAndTrim(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		out = append(out, part)
	}
	return out
}

func (s *Server) DiscoverPeers(context.Context) ([]string, error) {
	return s.discoveryPeers(), nil
}

func (s *Server) discoveryPeers() []string {
	return s.discovered.addresses()
}

func (s *Server) attachHost(h host.Host, cancel context.CancelFunc) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.host != nil {
		return fmt.Errorf("libp2p server is already running")
	}
	s.host = h
	s.pinger = ping.NewPingService(h)
	s.cancel = cancel
	return nil
}

func (s *Server) attachDiscovery(disco discovery.Discovery) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.host == nil {
		return
	}
	s.disco = disco
}

func (s *Server) attachDHT(dht *kaddht.IpfsDHT) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.host == nil {
		return
	}
	s.dht = dht
}

func (s *Server) loadOrCreateIdentity(ctx context.Context) (crypto.PrivKey, error) {
	storedKey, err := s.store.GetP2PIdentityPrivateKey(ctx)
	if err != nil {
		return nil, fmt.Errorf("load p2p identity: %w", err)
	}
	if len(storedKey) != 0 {
		privateKey, err := crypto.UnmarshalPrivateKey(storedKey)
		if err != nil {
			return nil, fmt.Errorf("decode stored p2p identity: %w", err)
		}
		return privateKey, nil
	}

	privateKey, _, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate p2p identity: %w", err)
	}
	privateKeyRaw, err := crypto.MarshalPrivateKey(privateKey)
	if err != nil {
		return nil, fmt.Errorf("marshal generated p2p identity: %w", err)
	}
	if err := s.store.UpsertP2PIdentityPrivateKey(ctx, privateKeyRaw); err != nil {
		return nil, fmt.Errorf("persist p2p identity: %w", err)
	}
	return privateKey, nil
}

func (s *Server) detachHost(h host.Host) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.host == h {
		s.host = nil
		s.dht = nil
		s.disco = nil
		s.pinger = nil
		s.cancel = nil
		s.discovered.reset()
		p2pDiscoveryPoolPeersMetric.Set(0)
	}
}

func connectBootstrapPeers(ctx context.Context, h host.Host, peers []peer.AddrInfo) int {
	connected := 0
	for _, info := range peers {
		connectCtx, cancel := context.WithTimeout(ctx, peerDiscoveryBootstrapConnectTimeout)
		err := h.Connect(connectCtx, info)
		cancel()
		if err != nil {
			p2pBootstrapConnectMetric.WithLabelValues("error").Inc()
			continue
		}
		p2pBootstrapConnectMetric.WithLabelValues("ok").Inc()
		connected++
	}
	return connected
}

func (s *Server) updateDHTRoutingTableMetric() {
	s.mu.Lock()
	dht := s.dht
	s.mu.Unlock()
	if dht == nil {
		p2pDHTRoutingTablePeersMetric.Set(0)
		return
	}
	p2pDHTRoutingTablePeersMetric.Set(float64(dht.RoutingTable().Size()))
}
