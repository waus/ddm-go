package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	rund "github.com/waus/ddm-go/internal/daemon"
	"github.com/waus/ddm-go/internal/flagutil"
	"github.com/waus/ddm-go/internal/httpcfg"
	svc "github.com/waus/ddm-go/pkg/service"
	p2pserver "github.com/waus/ddm-go/pkg/syncengine/transports/p2p"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flagutil.New("ddm-cli")
	workdir := fs.String("workdir", ".", "Path to directory with local database")
	enableHTTP := fs.Bool("http", false, "Start HTTP JSON sync API server")
	httpAddr := fs.String("http-addr", httpcfg.DefaultListenAddr, "HTTP listen address used with -http")
	p2pAddr := fs.String("p2p-addr", p2pserver.DefaultListenAddr, "libp2p listen multiaddr (comma-separated)")
	p2pPublicRelay := fs.Bool("p2p-public-relay", false, "Enable resource-limited public libp2p relay service (exposes this node to third-party relay traffic)")
	noiseGenerator := fs.Bool("noise-generator", false, "Publish random background sync blobs")
	upstreams := fs.String("upstreams", "", "Comma-separated list of upstream sync sources (http(s) URL, file:// SQLite URL, or libp2p multiaddr)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if rest := fs.Args(); len(rest) > 0 {
		return fmt.Errorf("unexpected positional argument %q", rest[0])
	}

	service, err := svc.NewApp(*workdir)
	if err != nil {
		return err
	}
	defer func() { _ = service.Close() }()

	daemonCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return rund.RunDaemon(daemonCtx, service, rund.Options{
		EnableHTTP:     *enableHTTP,
		HTTPAddr:       *httpAddr,
		P2PAddr:        *p2pAddr,
		P2PPublicRelay: *p2pPublicRelay,
		NoiseGenerator: *noiseGenerator,
		Upstreams:      flagutil.ParseCommaSeparated(*upstreams),
	})
}
