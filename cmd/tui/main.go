package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	ddmd "github.com/waus/ddm-go/internal/daemon"
	"github.com/waus/ddm-go/internal/flagutil"
	"github.com/waus/ddm-go/internal/httpcfg"
	svc "github.com/waus/ddm-go/pkg/service"
	p2pserver "github.com/waus/ddm-go/pkg/syncengine/transports/p2p"

	tea "github.com/charmbracelet/bubbletea"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flagutil.New("ddm-tui")
	workdir := fs.String("workdir", ".", "Path to directory with local database")
	logFilePath := fs.String("log-file", "ddm.log", "Path to the log file")
	enableHTTP := fs.Bool("http", false, "Start HTTP JSON sync API server")
	httpAddr := fs.String("http-addr", httpcfg.DefaultListenAddr, "HTTP listen address used with -http")
	p2pAddr := fs.String("p2p-addr", p2pserver.DefaultListenAddr, "libp2p listen multiaddr (comma-separated)")
	p2pPublicRelay := fs.Bool("p2p-public-relay", false, "Enable resource-limited public libp2p relay service (exposes this node to third-party relay traffic)")
	noiseGenerator := fs.Bool("noise-generator", false, "Publish random background sync blobs")
	upstreams := fs.String("upstreams", "", "Comma-separated list of upstream sync sources (http(s) URL, file:// SQLite URL, or libp2p multiaddr)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	logFile, err := setupLogger(*logFilePath)
	if err != nil {
		return err
	}
	defer func() {
		_ = logFile.Close()
	}()

	service, err := svc.NewApp(*workdir)
	if err != nil {
		return err
	}

	appCtx, cancelApp := context.WithCancel(context.Background())
	daemonCtx, cancelDaemon := context.WithCancel(context.Background())

	daemonRunCh := make(chan error, 1)
	go func() {
		daemonRunCh <- ddmd.RunDaemon(daemonCtx, service, ddmd.Options{
			EnableHTTP:     *enableHTTP,
			HTTPAddr:       *httpAddr,
			P2PAddr:        *p2pAddr,
			P2PPublicRelay: *p2pPublicRelay,
			NoiseGenerator: *noiseGenerator,
			Upstreams:      flagutil.ParseCommaSeparated(*upstreams),
		})
	}()

	program := tea.NewProgram(newAppModel(*workdir, appCtx, service), tea.WithAltScreen())
	daemonResultCh := make(chan error, 1)
	go func() {
		err := <-daemonRunCh
		if !ddmd.IsDone(err) {
			program.Send(daemonErrMsg{err: err})
		}
		daemonResultCh <- err
	}()

	_, err = program.Run()
	cancelApp()
	cancelDaemon()
	daemonErr := <-daemonResultCh
	closeErr := service.Close()
	if err != nil {
		return err
	}
	if !ddmd.IsDone(daemonErr) {
		return daemonErr
	}
	return closeErr
}

func setupLogger(logFilePath string) (*os.File, error) {
	logFile, err := os.OpenFile(logFilePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", logFilePath, err)
	}
	handler := slog.NewTextHandler(logFile, &slog.HandlerOptions{Level: slog.LevelInfo})
	slog.SetDefault(slog.New(handler))
	return logFile, nil
}
