package service

import (
	"context"
	"fmt"

	"github.com/waus/ddm-go/pkg/syncengine/transports/http"
	"github.com/waus/ddm-go/pkg/syncengine/transports/p2p"
)

func (a *App) StartHTTPDaemon(ctx context.Context, addr string) error {
	return a.syncWorker.AddServer(ctx, http.NewListenServer(addr))
}

func (a *App) StartP2PDaemon(ctx context.Context, rawListenAddrs string, publicRelay bool) error {
	server := p2p.NewListenServer(a.storage, rawListenAddrs, publicRelay)
	if err := a.syncWorker.RegisterTransport(ctx, server); err != nil {
		return err
	}
	if err := a.syncWorker.AddServer(ctx, server); err != nil {
		return err
	}
	for _, addr := range p2p.DefaultPeerExchangeAddrs() {
		if err := a.syncWorker.AddSource(ctx, addr); err != nil {
			return fmt.Errorf("add default p2p peer exchange source %q: %w", addr, err)
		}
	}
	return nil
}
