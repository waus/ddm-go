package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	listen := flag.String("listen", defaultListen, "Loopback HTTP listen address")
	seed := flag.Int64("seed", 1, "Workload random seed")
	latency := flag.Int("latency-ms", defaultLatencyMS, "Simulated round-trip RPC latency")
	profile := flag.Bool("profile", false, "Sample blocking and mutex contention for pprof")
	demo := flag.Bool("demo", false, "Start a six-node ring with a message job")
	mcp := flag.Bool("mcp", false, "Serve MCP on stdio, controlling an existing HTTP instance")
	endpoint := flag.String("url", "http://"+defaultListen, "HTTP instance controlled by MCP")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *mcp {
		return serveMCP(ctx, os.Stdin, os.Stdout, *endpoint)
	}
	if *latency < 0 || *latency > maxLatencyMS {
		return fmt.Errorf("latency-ms must be between 0 and %d", maxLatencyMS)
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("listen address must be loopback")
	}
	if *profile {
		runtime.SetBlockProfileRate(int(profileBlockInterval))
		previous := runtime.SetMutexProfileFraction(profileMutexFraction)
		defer runtime.SetBlockProfileRate(0)
		defer runtime.SetMutexProfileFraction(previous)
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	m := newManager(*seed, time.Duration(*latency)*time.Millisecond)
	defer m.close()
	if *demo {
		if err := m.demo(); err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: handler(m), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	fmt.Fprintf(os.Stderr, "Network benchmark: http://%s\n", listener.Addr())
	select {
	case err := <-done:
		if err != http.ErrServerClosed {
			return err
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
	}
	return nil
}
func (m *manager) demo() error {
	ids := []nodeID{}
	for i := range 6 {
		id, err := m.createNode(nodeConfig{Name: fmt.Sprintf("Node %d", i+1), Addresses: 2, Seeds: []seedConfig{{Prefix: "", Count: 24}}, Size: intRange{64, 1024}, TTL: intRange{120, 300}, TargetLeaves: 100000})
		if err != nil {
			return err
		}
		ids = append(ids, id)
	}
	for i, id := range ids {
		if err := m.connect(id, ids[(i+1)%len(ids)], true); err != nil {
			return err
		}
	}
	_, err := m.addJob(ids[0], m.nodes[ids[3]].addresses[0].String(), 1000)
	return err
}
