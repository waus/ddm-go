package p2p

import (
	"fmt"
	"net"
	"syscall"
	"testing"
)

func TestNormalizeListenAddrsUsesPreferredDefaultPort(t *testing.T) {
	got := normalizeListenAddrs(nil)
	want := []string{"/ip4/0.0.0.0/tcp/23708"}
	if len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("normalize listen addrs = %v, want %v", got, want)
	}
}

func TestListenAddrInUseDetectsBoundTCPPort(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen test port: %v", err)
	}
	defer func() { _ = listener.Close() }()

	addr := fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", listener.Addr().(*net.TCPAddr).Port)
	inUse, err := listenAddrInUse(addr)
	if err != nil {
		t.Fatalf("check listen addr: %v", err)
	}
	if !inUse {
		t.Fatalf("listen addr in use = false, want true")
	}
}

func TestDefaultPeerExchangeAddrsAreParseableAndCopied(t *testing.T) {
	addrs := DefaultPeerExchangeAddrs()
	if len(addrs) > 0 {
		if _, err := parsePeerAddrs(addrs, "test"); err != nil {
			t.Fatalf("parse default peer exchange addrs: %v", err)
		}
	}

	addrs = append(addrs, "/ip4/127.0.0.1/tcp/4001/p2p/12D3KooWQADsV7LGUXgzj2yJYwV9Dg6PGr3LW3BVteQZPFTYqxHT")
	if len(DefaultPeerExchangeAddrs()) == len(addrs) {
		t.Fatalf("default peer exchange addrs returned mutable backing slice")
	}
}

func TestShouldRetryWithRandomListenAddrOnlyForDefaultAddrInUse(t *testing.T) {
	addrInUseErr := fmt.Errorf("listen failed: %w", syscall.EADDRINUSE)

	tests := []struct {
		name        string
		listenAddrs []string
		err         error
		want        bool
	}{
		{
			name:        "default address in use",
			listenAddrs: []string{DefaultListenAddr},
			err:         addrInUseErr,
			want:        true,
		},
		{
			name:        "default address in use string",
			listenAddrs: []string{DefaultListenAddr},
			err:         fmt.Errorf("listen tcp4 0.0.0.0:23708: bind: address already in use"),
			want:        true,
		},
		{
			name:        "custom address in use",
			listenAddrs: []string{"/ip4/127.0.0.1/tcp/23708"},
			err:         addrInUseErr,
		},
		{
			name:        "default address invalid",
			listenAddrs: []string{DefaultListenAddr},
			err:         fmt.Errorf("invalid listen address"),
		},
		{
			name:        "multiple addresses",
			listenAddrs: []string{DefaultListenAddr, "/ip4/127.0.0.1/tcp/0"},
			err:         addrInUseErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldRetryWithRandomListenAddr(tt.listenAddrs, tt.err); got != tt.want {
				t.Fatalf("should retry = %v, want %v", got, tt.want)
			}
		})
	}
}
