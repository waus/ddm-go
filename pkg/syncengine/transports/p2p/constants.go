package p2p

import "time"

import "github.com/libp2p/go-libp2p/core/protocol"

const ProtocolID protocol.ID = "/ddm/rpc/1.0.0"

const ProtocolName = "p2p"

const (
	DefaultListenAddr = "/ip4/0.0.0.0/tcp/23708"
	randomListenAddr  = "/ip4/0.0.0.0/tcp/0"

	syncSourceRPCReadDeadline                   = 15 * time.Second
	syncSourceRPCWriteDeadline                  = 15 * time.Second
	syncSourceRPCRequestTimeout                 = 15 * time.Second
	maxSyncSourceRPCFrameBytes                  = 10 * 1024 * 1024
	maxSyncBlobLookupRequestIDs                 = 4096
	maxSyncBlobLookupPayloadBytes               = 2 * 1024 * 1024
	maxSyncBlobLookupResponseBytes              = 8 * 1024 * 1024
	messageIndexBranchChildrenSlots             = 16
	publicRelayReservationTTL                   = 30 * time.Minute
	publicRelayPerConnectionDurationLimit       = 60 * time.Second
	publicRelayPerConnectionDataLimit           = 256 * 1024
	publicRelayMaxReservations                  = 32
	publicRelayMaxCircuits                      = 8
	publicRelayMaxReservationsPerIP             = 2
	publicRelayMaxReservationsPerASN            = 8
	peerDiscoveryFastPollInterval               = 10 * time.Second
	peerDiscoverySlowPollInterval               = 10 * time.Minute
	peerDiscoveryPingInterval                   = 10 * time.Minute
	peerDiscoveryPingTimeout                    = 10 * time.Second
	peerDiscoveryAdvertiseRetryInterval         = 5 * time.Minute
	peerDiscoveryRequestTimeout                 = 60 * time.Second
	peerDiscoveryAdvertiseTimeout               = 90 * time.Second
	peerDiscoveryBootstrapConnectTimeout        = 16 * time.Second
	rpcStatusOK                           uint8 = 0
	rpcStatusUnavailable                  uint8 = 1
	rpcStatusBadRequest                   uint8 = 2
	rpcStatusInternal                     uint8 = 3
	rpcMethodGetConfigs                   uint8 = 1
	rpcMethodGetSyncBlobs                 uint8 = 2
	rpcMethodGetRoot                      uint8 = 3
	rpcMethodGetNode                      uint8 = 4
	rpcMethodGetDiscoveryPeers            uint8 = 5
	rpcMethodPushBlob                     uint8 = 6

	discoveryPeerPoolCapacity    = 100
	discoveryPeerMaxAddrsPerPeer = 16
)

var (
	rpcCBOREncMode        = mustRPCCBOREncMode()
	rpcCBORDecMode        = mustRPCCBORDecMode()
	peerDiscoveryKey      = hashDiscoveryNamespace("ddm/v1")
	discoveryDeniedRanges = mustParseDiscoveryDeniedRanges([]string{
		"0.0.0.0/8",
		"10.0.0.0/8",
		"100.64.0.0/10",
		"127.0.0.0/8",
		"169.254.0.0/16",
		"172.16.0.0/12",
		"192.0.0.0/24",
		"192.0.2.0/24",
		"192.168.0.0/16",
		"198.18.0.0/15",
		"198.51.100.0/24",
		"203.0.113.0/24",
		"224.0.0.0/4",
		"240.0.0.0/4",
		"::/128",
		"::1/128",
		"fc00::/7",
		"fe80::/10",
		"ff00::/8",
		"2001:db8::/32",
		"2001:2::/48",
	})

	defaultPeerExchangeAddrs = []string{}

	defaultStaticRelayAddrs = append([]string{
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
		"/dnsaddr/bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
		"/ip4/104.131.131.82/tcp/4001/p2p/QmaCpDMGvV2BGHeYERUEnRQAwe3N8SzbUtfsmvsqQLuvuJ",
		"/ip4/104.211.114.82/tcp/4001/p2p/QmSoLnSGccFuZQJzRadHn95W2CrSFmZuTdDWP8HXaHca9z",
	}, defaultPeerExchangeAddrs...)
)

const RPCMethodGetState uint8 = 7
const ShardDiscoveryNamespace = "ddm/shard/"

const ShardDiscoveryTimeout = 60 * time.Second
