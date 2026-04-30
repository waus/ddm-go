package daemon

import (
	"context"
	"errors"
	"log/slog"

	svc "github.com/waus/ddm-go/pkg/service"
)

type Options struct {
	EnableHTTP     bool
	HTTPAddr       string
	P2PAddr        string
	P2PPublicRelay bool
	Upstreams      []string
	NoiseGenerator bool
}

func RunDaemon(ctx context.Context, service *svc.App, options Options) error {
	daemonCtx, stop := context.WithCancel(ctx)
	defer stop()

	if err := service.StartP2PDaemon(daemonCtx, options.P2PAddr, options.P2PPublicRelay); err != nil {
		return trimCancellation(err)
	}
	if options.EnableHTTP {
		if err := service.StartHTTPDaemon(daemonCtx, options.HTTPAddr); err != nil {
			return trimCancellation(err)
		}
	}
	for _, upstream := range options.Upstreams {
		if err := service.AddSource(daemonCtx, upstream); err != nil {
			slog.Error("failed to add sync source", "error", err)
			return err
		}
	}
	if options.NoiseGenerator {
		service.StartNoiseGenerator(daemonCtx)
	}

	<-daemonCtx.Done()
	return trimCancellation(daemonCtx.Err())
}

func IsDone(err error) bool {
	return err == nil || errors.Is(err, context.Canceled)
}

func trimCancellation(err error) error {
	if IsDone(err) {
		return nil
	}
	return err
}
