package service

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/waus/ddm-go/pkg/model"
)

func (w *syncWorker) addServer(ctx context.Context, server model.Server) error {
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
	if err := w.restoreStoredPeerSources(ctx, server); err != nil {
		server.Stop(ctx)
		return err
	}
	w.appendServer(server)
	return nil
}

func (w *syncWorker) restoreStoredPeerSources(ctx context.Context, server model.Server) error {
	peers, err := w.storage.ListPeers(ctx)
	if err != nil {
		return err
	}
	for _, peer := range peers {
		if !server.PeerMatch(peer.ID) {
			continue
		}
		source, err := server.CreatePeerSource(ctx, peer.ID)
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

func (w *syncWorker) stopServers(ctx context.Context) {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	for _, server := range w.servers {
		server.Stop(ctx)
	}
}

func (w *syncWorker) appendServer(server model.Server) {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	w.servers = append(w.servers, server)
}

func (w *syncWorker) activeServerProtocols() []string {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	out := make([]string, 0, len(w.servers))
	for _, server := range w.servers {
		out = append(out, server.ProtocolName())
	}
	return out
}

func (w *syncWorker) matchServer(id string) model.Server {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	for _, server := range w.servers {
		if server.PeerMatch(id) {
			return server
		}
	}
	return nil
}

func (w *syncWorker) runPeerDiscoveryWorker(ctx context.Context) {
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

func (w *syncWorker) pex(ctx context.Context) {
	for _, source := range w.peerExchangeSources() {
		peers, err := source.DiscoverPeers(ctx)
		if err != nil {
			slog.Debug("discover source peers failed", "source_id", source.ID(), "error", err)
			continue
		}
		addDiscoveredPeers(ctx, peers, w.AddSource)
	}
}

func (w *syncWorker) discoverPeers(ctx context.Context) {
	for _, server := range w.peerDiscroveryServers() {
		peers, err := server.DiscoverPeers(ctx)
		if err != nil {
			slog.Debug("discover server peers failed", "protocol", server.ProtocolName(), "error", err)
			continue
		}
		addDiscoveredPeers(ctx, peers, w.AddSource)
	}
}

func (w *syncWorker) peerDiscroveryServers() []model.Server {
	w.serversMu.Lock()
	defer w.serversMu.Unlock()
	var out []model.Server
	for _, server := range w.servers {
		if server.Flags().Has(model.ServerFlagsDiscovery) {
			out = append(out, server)
		}
	}
	return out
}

func (w *syncWorker) peerExchangeSources() []model.Source {
	return w.sources.peerExchangeSources()
}

func addDiscoveredPeers(ctx context.Context, peers []string, addSource func(context.Context, string) error) {
	for _, peer := range peers {
		if err := addSource(ctx, peer); err != nil {
			slog.Warn("add discovered sync source failed", "peer", peer, "error", err)
		}
	}
}
