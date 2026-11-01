package p2p

import (
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"syscall"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	ma "github.com/multiformats/go-multiaddr"
)

func normalizeListenAddrs(raw []string) []string {
	if len(raw) == 0 {
		return []string{DefaultListenAddr}
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		for _, part := range strings.Split(item, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			out = append(out, part)
		}
	}
	if len(out) == 0 {
		return []string{DefaultListenAddr}
	}
	return out
}

func shouldRetryWithRandomListenAddr(listenAddrs []string, err error) bool {
	if len(listenAddrs) != 1 || listenAddrs[0] != DefaultListenAddr {
		return false
	}
	return isAddrInUseError(err)
}

func shouldCheckDefaultListenAddr(listenAddrs []string) bool {
	return len(listenAddrs) == 1 && listenAddrs[0] == DefaultListenAddr
}

func listenAddrInUse(addr string) (bool, error) {
	maddr, err := ma.NewMultiaddr(addr)
	if err != nil {
		return false, fmt.Errorf("parse listen multiaddr: %w", err)
	}
	ip, err := maddr.ValueForProtocol(ma.P_IP4)
	if err != nil {
		return false, fmt.Errorf("listen multiaddr must include ip4: %w", err)
	}
	port, err := maddr.ValueForProtocol(ma.P_TCP)
	if err != nil {
		return false, fmt.Errorf("listen multiaddr must include tcp: %w", err)
	}
	listener, err := net.Listen("tcp4", net.JoinHostPort(ip, port))
	if err != nil {
		if isAddrInUseError(err) {
			return true, nil
		}
		return false, err
	}
	if err := listener.Close(); err != nil {
		return false, err
	}
	return false, nil
}

func isAddrInUseError(err error) bool {
	return errors.Is(err, syscall.EADDRINUSE) || strings.Contains(strings.ToLower(err.Error()), "address already in use")
}

// DefaultPeerExchangeAddrs returns built-in p2p sources used to seed peer exchange.
func DefaultPeerExchangeAddrs() []string {
	return append([]string(nil), defaultPeerExchangeAddrs...)
}

func parsePeerAddrs(raw []string, purpose string) ([]peer.AddrInfo, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%s peer list is empty", purpose)
	}
	out := make([]peer.AddrInfo, 0, len(raw))
	for _, item := range raw {
		maddr, err := ma.NewMultiaddr(strings.TrimSpace(item))
		if err != nil {
			return nil, fmt.Errorf("parse %s peer multiaddr %q: %w", purpose, item, err)
		}
		info, err := peer.AddrInfoFromP2pAddr(maddr)
		if err != nil {
			return nil, fmt.Errorf("parse %s peer %q: %w", purpose, item, err)
		}
		out = append(out, *info)
	}
	return out, nil
}

func countRelayCircuitAddrs(addrs []string) int {
	relayCount := 0
	for _, addr := range addrs {
		if strings.Contains(addr, "/p2p-circuit") {
			relayCount++
		}
	}
	return relayCount
}

func fullP2PAddrs(h host.Host) []string {
	peerSuffix, err := ma.NewMultiaddr("/p2p/" + h.ID().String())
	if err != nil {
		return nil
	}
	rawAddrs := append([]ma.Multiaddr(nil), h.Addrs()...)
	for _, addr := range h.Peerstore().Addrs(h.ID()) {
		if _, err := addr.ValueForProtocol(ma.P_CIRCUIT); err == nil {
			rawAddrs = append(rawAddrs, addr)
		}
	}
	rawAddrs = ma.Unique(rawAddrs)
	out := make([]string, 0, len(rawAddrs))
	for _, addr := range rawAddrs {
		out = append(out, addr.Encapsulate(peerSuffix).String())
	}
	sort.Strings(out)
	return out
}

func publicRelayResources() relay.Resources {
	resources := relay.DefaultResources()
	resources.ReservationTTL = publicRelayReservationTTL
	resources.MaxReservations = publicRelayMaxReservations
	resources.MaxCircuits = publicRelayMaxCircuits
	resources.MaxReservationsPerIP = publicRelayMaxReservationsPerIP
	resources.MaxReservationsPerASN = publicRelayMaxReservationsPerASN
	if resources.Limit == nil {
		resources.Limit = relay.DefaultLimit()
	}
	resources.Limit.Duration = publicRelayPerConnectionDurationLimit
	resources.Limit.Data = publicRelayPerConnectionDataLimit
	return resources
}
