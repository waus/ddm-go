package p2p

import (
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	p2pPublicRelayEnabledMetric = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ddm_p2p_public_relay_enabled",
		Help: "Whether the local libp2p node runs a public relay service.",
	})
	p2pBootstrapPeersMetric = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ddm_p2p_bootstrap_peers",
		Help: "Bootstrap peer counts used for DHT initialization.",
	}, []string{"state"})
	p2pBootstrapConnectMetric = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ddm_p2p_bootstrap_connect_total",
		Help: "Bootstrap connect attempts made by the local node.",
	}, []string{"result"})
	p2pDHTRoutingTablePeersMetric = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ddm_p2p_dht_routing_table_peers",
		Help: "Current number of peers in the local DHT routing table.",
	})
	p2pDHTAdvertiseMetric = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ddm_p2p_dht_advertise_total",
		Help: "DHT advertise attempts for peer discovery key.",
	}, []string{"result"})
	p2pDHTFindPeersMetric = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ddm_p2p_dht_find_peers_total",
		Help: "DHT find peers attempts for peer discovery key.",
	}, []string{"result"})
	p2pDHTDiscoveredAddressesMetric = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ddm_p2p_dht_discovered_addresses",
		Help: "Number of remote peer addresses discovered in the latest DHT poll.",
	})
	p2pDiscoveryPoolPeersMetric = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ddm_p2p_discovery_pool_peers",
		Help: "Current number of peers in the local discovery pool.",
	})
	p2pRelaySelfAddressesMetric = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ddm_p2p_relay_self_addresses",
		Help: "Number of local relay-capable /p2p-circuit self addresses.",
	})
	p2pConnectionsOpenMetric = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ddm_p2p_connections_open",
		Help: "Current number of open libp2p connections by direction.",
	}, []string{"direction"})
	p2pConnectionEventsMetric = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ddm_p2p_connection_events_total",
		Help: "Number of libp2p connection events by direction and type.",
	}, []string{"direction", "event"})
	p2pConnectedPeersMetric = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "ddm_p2p_connected_peers",
		Help: "Current number of peers with active libp2p connections.",
	})
)

func registerConnectionMetrics(h host.Host) *network.NotifyBundle {
	bundle := &network.NotifyBundle{
		ConnectedF: func(n network.Network, conn network.Conn) {
			direction := connectionDirectionLabel(conn.Stat().Direction)
			p2pConnectionEventsMetric.WithLabelValues(direction, "connected").Inc()
			updateConnectionMetrics(n)
		},
		DisconnectedF: func(n network.Network, conn network.Conn) {
			direction := connectionDirectionLabel(conn.Stat().Direction)
			p2pConnectionEventsMetric.WithLabelValues(direction, "disconnected").Inc()
			updateConnectionMetrics(n)
		},
	}
	h.Network().Notify(bundle)
	updateConnectionMetrics(h.Network())
	return bundle
}

func updateConnectionMetrics(n network.Network) {
	inbound := 0
	outbound := 0
	unknown := 0
	for _, conn := range n.Conns() {
		switch conn.Stat().Direction {
		case network.DirInbound:
			inbound++
		case network.DirOutbound:
			outbound++
		default:
			unknown++
		}
	}
	p2pConnectionsOpenMetric.WithLabelValues("inbound").Set(float64(inbound))
	p2pConnectionsOpenMetric.WithLabelValues("outbound").Set(float64(outbound))
	p2pConnectionsOpenMetric.WithLabelValues("unknown").Set(float64(unknown))
	p2pConnectedPeersMetric.Set(float64(len(n.Peers())))
}

func connectionDirectionLabel(direction network.Direction) string {
	switch direction {
	case network.DirInbound:
		return "inbound"
	case network.DirOutbound:
		return "outbound"
	default:
		return "unknown"
	}
}
