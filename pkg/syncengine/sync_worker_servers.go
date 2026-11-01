package syncengine

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/waus/ddm-go/pkg/model"
)

// AddServer starts a listener independently of outgoing transport registration.
func (w *Worker) AddServer(ctx context.Context, server model.Server) error {
	if server == nil {
		return fmt.Errorf("sync server must not be nil")
	}
	name := server.ProtocolName()
	if name == "" {
		return fmt.Errorf("sync server protocol name must not be empty")
	}
	if err := server.Start(ctx, w); err != nil {
		return err
	}
	w.appendServer(server)
	return nil
}

// RegisterTransport enables outgoing sources and restores matching stored peers.
func (w *Worker) RegisterTransport(ctx context.Context, transport model.Transport) error {
	if transport == nil || transport.ProtocolName() == "" {
		return fmt.Errorf("sync transport protocol name must not be empty")
	}
	if err := w.restoreStoredPeerSources(ctx, transport); err != nil {
		return err
	}
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	w.transports = append(w.transports, transport)
	return nil
}

func (w *Worker) restoreStoredPeerSources(ctx context.Context, transport model.Transport) error {
	peers, err := w.storage.ListPeers(ctx)
	if err != nil {
		return err
	}
	for _, peer := range peers {
		if !transport.PeerMatch(peer.ID) {
			continue
		}
		source, err := transport.CreatePeerSource(ctx, peer.ID)
		if err != nil {
			slog.Warn("restore stored sync source failed", "source_id", peer.ID, "error", err)
			continue
		}
		added, err := w.sources.AddStored(source, peer)
		if err != nil {
			source.Stop()
			return err
		}
		if !added {
			source.Stop()
		}
	}
	return nil
}

func (w *Worker) stopServers(ctx context.Context) {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	for _, server := range w.servers {
		server.Stop(ctx)
	}
}

func (w *Worker) appendServer(server model.Server) {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	w.servers = append(w.servers, server)
}

// ActiveServerProtocols returns protocol names for currently registered servers.
func (w *Worker) ActiveServerProtocols() []string {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	out := make([]string, 0, len(w.servers))
	for _, server := range w.servers {
		out = append(out, server.ProtocolName())
	}
	return out
}

func (w *Worker) matchTransport(id string) model.Transport {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	for _, transport := range w.transports {
		if transport.PeerMatch(id) {
			return transport
		}
	}
	return nil
}

func (w *Worker) runPeerDiscoveryWorker(ctx context.Context) {
	discoveryTicker := time.NewTicker(time.Second)
	defer discoveryTicker.Stop()
	pexTicker := time.NewTicker(time.Second)
	defer pexTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-discoveryTicker.C:
			w.discoverPeers(ctx)
			discoveryTicker.Reset(time.Second * 10)
		case <-pexTicker.C:
			w.pex(ctx)
			pexTicker.Reset(time.Minute)
		}
	}
}

func (w *Worker) pex(ctx context.Context) {
	for _, source := range w.peerExchangeSources() {
		peers, err := source.DiscoverPeers(ctx)
		if err != nil {
			slog.Debug("discover source peers failed", "source_id", source.ID(), "error", err)
			continue
		}
		addDiscoveredPeers(ctx, peers, w.AddSource)
	}
}

func (w *Worker) discoverPeers(ctx context.Context) {
	for _, transport := range w.peerDiscoveryTransports() {
		peers, err := transport.DiscoverPeers(ctx)
		if err != nil {
			slog.Debug("discover transport peers failed", "protocol", transport.ProtocolName(), "error", err)
			continue
		}
		addDiscoveredPeers(ctx, peers, w.AddSource)
	}
}

func (w *Worker) peerDiscoveryTransports() []model.PeerDiscoverer {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	var out []model.PeerDiscoverer
	for _, transport := range w.transports {
		if discovery, ok := transport.(model.PeerDiscoverer); ok {
			out = append(out, discovery)
		}
	}
	return out
}

func (w *Worker) peerExchangeSources() []model.Source {
	return w.sources.peerExchangeSources()
}

func addDiscoveredPeers(ctx context.Context, peers []string, addSource func(context.Context, string) error) {
	for _, peer := range peers {
		if err := addSource(ctx, peer); err != nil {
			slog.Warn("add discovered sync source failed", "peer", peer, "error", err)
		}
	}
}
