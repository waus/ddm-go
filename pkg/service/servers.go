package service

import (
	"context"
	"fmt"

	"github.com/waus/ddm-go/pkg/service/http"
	p2pserver "github.com/waus/ddm-go/pkg/service/p2p"
)

func (a *App) StartHTTPDaemon(ctx context.Context, addr string) error {
	return a.syncWorker.addServer(ctx, http.NewListenServer(addr))
}

func (a *App) StartP2PDaemon(ctx context.Context, rawListenAddrs string, publicRelay bool) error {
	server := p2pserver.NewListenServer(a.storage, rawListenAddrs, publicRelay)
	if err := a.syncWorker.addServer(ctx, server); err != nil {
		return err
	}
	for _, addr := range p2pserver.DefaultPeerExchangeAddrs() {
		if err := a.syncWorker.AddSource(ctx, addr); err != nil {
			return fmt.Errorf("add default p2p peer exchange source %q: %w", addr, err)
		}
	}
	return nil
}
