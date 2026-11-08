package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
	"github.com/waus/ddm-go/pkg/syncengine"
)

type nodeID string
type jobID uint64
type intRange struct {
	Min int `json:"min"`
	Max int `json:"max"`
}

func (r intRange) validate(name string, lower, upper int) error {
	if r.Min < lower || r.Max < r.Min || r.Max > upper {
		return fmt.Errorf("%s requires %d <= min <= max <= %d", name, lower, upper)
	}
	return nil
}
func (r intRange) sample(rng *rand.Rand) int { return r.Min + rng.Intn(r.Max-r.Min+1) }

type seedConfig struct {
	Prefix proto.StreamPrefix `json:"prefix"`
	Count  int                `json:"count"`
}
type nodeConfig struct {
	Name                   string       `json:"name"`
	Addresses              int          `json:"addresses"`
	AddressPrefixSeedCount int          `json:"address_prefix_seed_count,omitempty"`
	Seeds                  []seedConfig `json:"seeds"`
	Size                   intRange     `json:"size"`
	TTL                    intRange     `json:"ttl"`
	TargetLeaves           uint32       `json:"target_leaves"`
}

func (c nodeConfig) validate() error {
	if len(c.Name) > 80 {
		return fmt.Errorf("name is limited to 80 bytes")
	}
	if c.Addresses < 0 || c.Addresses > maxAddresses {
		return fmt.Errorf("addresses must be between 0 and %d", maxAddresses)
	}
	if c.TargetLeaves == 0 {
		return fmt.Errorf("target_leaves must be positive")
	}
	if err := c.Size.validate("size", 1, proto.MaxMessagePayloadBytes-messageNonceBytes); err != nil {
		return err
	}
	if err := c.TTL.validate("ttl", 1, maxTTLSeconds); err != nil {
		return err
	}
	if c.AddressPrefixSeedCount < 0 || c.AddressPrefixSeedCount > maxSeedBlobs/max(1, min(c.Addresses, 16)) {
		return fmt.Errorf("address prefix seed count exceeds node seed limit")
	}
	if c.AddressPrefixSeedCount > 0 && c.Addresses == 0 {
		return fmt.Errorf("address prefix seeds require at least one address")
	}
	total := c.AddressPrefixSeedCount * min(c.Addresses, 16)
	for _, s := range c.Seeds {
		p, err := proto.ParseStreamPrefix(string(s.Prefix))
		if err != nil || p != s.Prefix {
			return fmt.Errorf("invalid canonical stream prefix %q", s.Prefix)
		}
		if s.Count < 0 || s.Count > maxSeedBlobs-total {
			return fmt.Errorf("seed count must total at most %d", maxSeedBlobs)
		}
		total += s.Count
	}
	return nil
}

type virtualNode struct {
	arrivalsMu sync.Mutex
	arrivals   map[proto.SyncBlobID]uint32
	id         nodeID
	config     nodeConfig
	addresses  []proto.Address
	stats      *counters
	store      *memoryStore
	worker     *syncengine.Worker
	shards     *syncengine.ShardPolicy
}
type job struct {
	ID        jobID  `json:"id"`
	From      nodeID `json:"from"`
	To        string `json:"to"`
	EveryMS   int    `json:"every_ms"`
	Sent      uint64 `json:"sent"`
	Errors    uint64 `json:"errors"`
	LastError string `json:"last_error,omitempty"`
	target    *virtualNode
	address   proto.Address
	next      time.Time
}
type trackedMessage struct {
	origin, target *virtualNode
	created        time.Time
	expires        uint32
	delivered      bool
}
type deliveryEvent struct {
	From    nodeID    `json:"from"`
	To      nodeID    `json:"to"`
	DelayMS float64   `json:"delay_ms"`
	At      time.Time `json:"at"`
}
type messageTracker struct {
	sent       uint64
	mu         sync.Mutex
	messages   map[proto.SyncBlobID]*trackedMessage
	events     []deliveryEvent
	delivered  uint64
	totalDelay time.Duration
}

func (t *messageTracker) receive(receiver nodeID, id proto.SyncBlobID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	message := t.messages[id]
	if message == nil || message.delivered || message.target.id != receiver {
		return
	}
	message.delivered = true
	message.target.stats.receivedMessages.Add(1)
	message.origin.stats.deliveredMessages.Add(1)
	delay := time.Since(message.created)
	t.delivered++
	t.totalDelay += delay
	t.events = append(t.events, deliveryEvent{message.origin.id, receiver, float64(delay) / float64(time.Millisecond), time.Now()})
	if len(t.events) > maxEvents {
		t.events = slices.Clone(t.events[len(t.events)-maxEvents:])
	}
}

type manager struct {
	op       sync.Mutex // Serializes lifecycle and workload mutations.
	mu       sync.Mutex // Protects topology and RPC execution against deletion.
	nodes    map[nodeID]*virtualNode
	links    map[linkKey]*link
	jobs     map[jobID]*job
	rng      *rand.Rand
	seed     int64
	serial   uint64
	nextNode uint64
	nextJob  jobID
	latency  time.Duration
	tracker  *messageTracker
	cancel   context.CancelFunc
	done     chan struct{}
	closed   bool
	started  time.Time
}

func newManager(seed int64, latency time.Duration) *manager {
	ctx, cancel := context.WithCancel(context.Background())
	m := &manager{nodes: make(map[nodeID]*virtualNode), links: make(map[linkKey]*link), jobs: make(map[jobID]*job), rng: rand.New(rand.NewSource(seed)), seed: seed, latency: latency, tracker: &messageTracker{messages: make(map[proto.SyncBlobID]*trackedMessage)}, cancel: cancel, done: make(chan struct{}), started: time.Now()}
	go m.run(ctx)
	return m
}
func (m *manager) createNode(c nodeConfig) (nodeID, error) {
	if err := c.validate(); err != nil {
		return "", err
	}
	m.op.Lock()
	defer m.op.Unlock()
	if m.closed {
		return "", fmt.Errorf("manager closed")
	}
	if len(m.nodes) >= maxNodes {
		return "", fmt.Errorf("node limit reached")
	}
	m.nextNode++
	id := nodeID(fmt.Sprintf("n%d", m.nextNode))
	n := &virtualNode{id: id, config: c, stats: &counters{}, arrivals: make(map[proto.SyncBlobID]uint32)}
	if n.config.Name == "" {
		n.config.Name = string(id)
	}
	streams := make([]proto.StreamID, 0, c.Addresses)
	for range c.Addresses {
		key := make([]byte, 32)
		_, _ = m.rng.Read(key)
		address, err := proto.NewAddressV1(key, 0)
		if err != nil {
			return "", err
		}
		n.addresses = append(n.addresses, address)
		streams = append(streams, address.StreamID())
	}
	if c.AddressPrefixSeedCount > 0 {
		seen := make(map[proto.StreamPrefix]bool)
		n.config.Seeds = slices.Clone(c.Seeds)
		for _, stream := range streams {
			prefix := proto.StreamPrefix(stream.Hex()[:1])
			if !seen[prefix] {
				seen[prefix] = true
				n.config.Seeds = append(n.config.Seeds, seedConfig{Prefix: prefix, Count: c.AddressPrefixSeedCount})
			}
		}
	}

	n.store = newMemoryStore(func(ctx context.Context, blob proto.SyncBlobID) {
		if n.worker != nil {
			n.stats.newImports.Add(1)
		}
		m.tracker.receive(id, blob)
	})
	for _, s := range n.config.Seeds {
		for range s.Count {
			hex := fmt.Sprintf("%08x", m.rng.Uint32())
			stream, err := proto.ParseStreamIDHex(string(s.Prefix) + hex[len(s.Prefix):])
			if err != nil {
				return "", err
			}
			blob, err := m.makeBlob(n, stream, false)
			if err != nil {
				return "", err
			}
			if _, err = n.store.InsertSyncBlob(context.Background(), blob); err != nil {
				return "", err
			}
		}
	}
	n.shards = syncengine.NewShardPolicy(c.TargetLeaves, func(context.Context) ([]proto.StreamID, error) { return slices.Clone(streams), nil })
	worker, err := syncengine.NewWorker(n.store, benchmarkConfigs{}, func(context.Context, proto.EncryptedMessage) error { return nil }, validateFakeBlob, n.shards)
	if err != nil {
		return "", err
	}
	n.worker = worker
	if err = worker.RegisterTransport(context.Background(), &memoryTransport{manager: m, owner: n}); err != nil {
		worker.Stop()
		return "", err
	}
	m.mu.Lock()
	m.nodes[id] = n
	m.mu.Unlock()
	return id, nil
}
func (m *manager) makeBlob(n *virtualNode, stream proto.StreamID, local bool) (model.SyncBlob, error) {
	ttl := uint32(n.config.TTL.sample(m.rng))
	payload := make([]byte, messageNonceBytes+n.config.Size.sample(m.rng))
	_, _ = m.rng.Read(payload)
	m.serial++
	binary.BigEndian.PutUint64(payload[:messageNonceBytes], m.serial)
	encrypted := proto.EncryptedMessage{Version: proto.EncryptedMessageVersionV1, TTL: ttl, ExpiresTime: uint32(time.Now().Unix()) + ttl, StreamNumber: stream, Payload: payload}
	object, err := encrypted.MarshalCBOR()
	if err != nil {
		return model.SyncBlob{}, err
	}
	data, err := (proto.PowEnvelope{Version: proto.PowEnvelopeVersionV1, Algorithm: proto.PowAlgorithmVDFRSA, Object: object}).MarshalCBOR()
	if err != nil {
		return model.SyncBlob{}, err
	}
	source := model.SyncBlobSourceImported
	if local {
		source = model.SyncBlobSourceLocal
	}
	return model.SyncBlob{BlobID: proto.DeriveSyncBlobID(stream, data), Blob: data, Source: source, ExpiresAt: encrypted.ExpiresTime}, nil
}
func (m *manager) deleteNode(id nodeID) error {
	m.op.Lock()
	defer m.op.Unlock()
	return m.deleteNodeLocked(id)
}
func (m *manager) deleteNodeLocked(id nodeID) error {
	m.mu.Lock()
	n := m.nodes[id]
	if n == nil {
		m.mu.Unlock()
		return fmt.Errorf("unknown node %q", id)
	}
	for key, l := range m.links {
		if key.A == id || key.B == id {
			l.stop()
			delete(m.links, key)
		}
	}
	delete(m.nodes, id)
	peers := make([]*virtualNode, 0, len(m.nodes))
	for _, peer := range m.nodes {
		peers = append(peers, peer)
	}
	m.mu.Unlock()
	for _, peer := range peers {
		peer.worker.RemoveSource(memoryProtocol + string(id))
	}
	for jid, j := range m.jobs {
		if j.From == id || j.target == n {
			delete(m.jobs, jid)
		}
	}
	n.worker.Stop()
	m.tracker.mu.Lock()
	for bid, msg := range m.tracker.messages {
		if msg.origin == n || msg.target == n {
			delete(m.tracker.messages, bid)
		}
	}
	m.tracker.mu.Unlock()
	return nil
}
func (m *manager) connect(a, b nodeID, enabled bool) error {
	m.op.Lock()
	defer m.op.Unlock()
	key := newLinkKey(a, b)
	m.mu.Lock()
	from, to := m.nodes[a], m.nodes[b]
	if from == nil || to == nil || a == b {
		m.mu.Unlock()
		return fmt.Errorf("link requires two distinct existing nodes")
	}
	existing := m.links[key]
	if !enabled {
		if existing != nil {
			existing.stop()
			delete(m.links, key)
		}
		m.mu.Unlock()
		from.worker.RemoveSource(memoryProtocol + string(b))
		to.worker.RemoveSource(memoryProtocol + string(a))
		return nil
	}
	if existing != nil {
		m.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.links[key] = &link{key: key, ctx: ctx, cancel: cancel, created: time.Now(), methods: make(map[string]uint64)}
	m.mu.Unlock()
	if err := from.worker.AddSource(context.Background(), memoryProtocol+string(b)); err != nil {
		return err
	}
	return to.worker.AddSource(context.Background(), memoryProtocol+string(a))
}
func (m *manager) setLatency(ms int) error {
	if ms < 0 || ms > maxLatencyMS {
		return fmt.Errorf("latency_ms must be between 0 and %d", maxLatencyMS)
	}
	m.mu.Lock()
	m.latency = time.Duration(ms) * time.Millisecond
	m.mu.Unlock()
	return nil
}
func (m *manager) resolveRecipient(from nodeID, raw string) (*virtualNode, *virtualNode, proto.Address, error) {
	sender := m.nodes[from]
	if sender == nil {
		return nil, nil, proto.Address{}, fmt.Errorf("unknown sender")
	}
	address, err := proto.ParseAddress(raw)
	if err != nil {
		return nil, nil, address, err
	}
	for _, node := range m.nodes {
		if slices.Contains(node.addresses, address) {
			return sender, node, address, nil
		}
	}
	return nil, nil, address, fmt.Errorf("recipient address does not belong to a node")
}
func (m *manager) send(from nodeID, to string) (proto.SyncBlobID, error) {
	m.op.Lock()
	defer m.op.Unlock()
	sender, target, address, err := m.resolveRecipient(from, to)
	if err != nil {
		return proto.SyncBlobID{}, err
	}
	return m.sendLocked(sender, target, address)
}
func (m *manager) sendLocked(sender, target *virtualNode, address proto.Address) (proto.SyncBlobID, error) {
	blob, err := m.makeBlob(sender, address.StreamID(), true)
	if err != nil {
		return blob.BlobID, err
	}
	m.tracker.mu.Lock()
	m.tracker.messages[blob.BlobID] = &trackedMessage{origin: sender, target: target, created: time.Now(), expires: blob.ExpiresAt}
	m.tracker.mu.Unlock()
	if _, err = sender.store.InsertSyncBlob(context.Background(), blob); err == nil {
		err = sender.worker.AddBlob(blob)
	}
	if err != nil {
		sender.stats.failedMessages.Add(1)
		return blob.BlobID, err
	}
	sender.stats.sentMessages.Add(1)
	m.tracker.mu.Lock()
	m.tracker.sent++
	m.tracker.mu.Unlock()
	if sender == target {
		m.tracker.receive(target.id, blob.BlobID)
	}
	return blob.BlobID, nil
}
func (m *manager) addJob(from nodeID, to string, everyMS int) (jobID, error) {
	if everyMS < 10 || everyMS > maxJobIntervalMS {
		return 0, fmt.Errorf("every_ms must be between 10 and %d", maxJobIntervalMS)
	}
	m.op.Lock()
	defer m.op.Unlock()
	if len(m.jobs) >= maxJobs {
		return 0, fmt.Errorf("job limit reached")
	}
	_, target, address, err := m.resolveRecipient(from, to)
	if err != nil {
		return 0, err
	}
	m.nextJob++
	id := m.nextJob
	m.jobs[id] = &job{ID: id, From: from, To: address.String(), EveryMS: everyMS, target: target, address: address, next: time.Now()}
	return id, nil
}
func (m *manager) deleteJob(id jobID) error {
	m.op.Lock()
	defer m.op.Unlock()
	if m.jobs[id] == nil {
		return fmt.Errorf("unknown job")
	}
	delete(m.jobs, id)
	return nil
}
func (m *manager) run(ctx context.Context) {
	defer close(m.done)
	ticker := time.NewTicker(jobTick)
	defer ticker.Stop()
	cleanup := time.NewTicker(time.Second)
	defer cleanup.Stop()
	arrivalsCleanup := time.NewTicker(arrivalsCleanupInterval)
	defer arrivalsCleanup.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			m.op.Lock()
			for _, j := range m.jobs {
				if !now.Before(j.next) {
					_, err := m.sendLocked(m.nodes[j.From], j.target, j.address)
					if err != nil {
						j.Errors++
						j.LastError = err.Error()
					} else {
						j.Sent++
					}
					j.next = now.Add(time.Duration(j.EveryMS) * time.Millisecond)
				}
			}
			m.op.Unlock()
		case <-arrivalsCleanup.C:
			m.mu.Lock()
			nodes := make([]*virtualNode, 0, len(m.nodes))
			for _, n := range m.nodes {
				nodes = append(nodes, n)
			}
			m.mu.Unlock()
			now := uint32(time.Now().Unix())
			for _, n := range nodes {
				n.arrivalsMu.Lock()
				for id, expires := range n.arrivals {
					if expires <= now {
						delete(n.arrivals, id)
					}
				}
				n.arrivalsMu.Unlock()
			}
		case <-cleanup.C:
			m.tracker.mu.Lock()
			for id, msg := range m.tracker.messages {
				if msg.expires <= uint32(time.Now().Unix()) {
					delete(m.tracker.messages, id)
				}
			}
			m.tracker.mu.Unlock()
		}
	}
}
func (m *manager) close() {
	m.cancel()
	<-m.done
	m.op.Lock()
	defer m.op.Unlock()
	m.closed = true
	for id := range m.nodes {
		_ = m.deleteNodeLocked(id)
	}
}

type nodeSnapshot struct {
	PushDuplicates    uint64               `json:"push_duplicates"`
	RepeatedResponses uint64               `json:"repeated_responses"`
	NewImports        uint64               `json:"new_imports"`
	AddressStreams    map[string]string    `json:"address_streams"`
	ID                nodeID               `json:"id"`
	Config            nodeConfig           `json:"config"`
	Addresses         []string             `json:"addresses"`
	Coverage          []proto.StreamPrefix `json:"coverage"`
	Blobs             int                  `json:"blobs"`
	Bytes             uint64               `json:"bytes"`
	Prefixes          map[string]int       `json:"prefixes"`
	SentBlobs         uint64               `json:"sent_blobs"`
	ReceivedBlobs     uint64               `json:"received_blobs"`
	Duplicates        uint64               `json:"duplicates"`
	SentMessages      uint64               `json:"sent_messages"`
	ReceivedMessages  uint64               `json:"received_messages"`
	DeliveredMessages uint64               `json:"delivered_messages"`
	FailedMessages    uint64               `json:"failed_messages"`
}
type snapshot struct {
	Sent           uint64          `json:"sent"`
	Nodes          []nodeSnapshot  `json:"nodes"`
	Links          []linkSnapshot  `json:"links"`
	Jobs           []job           `json:"jobs"`
	Events         []deliveryEvent `json:"events"`
	LatencyMS      int64           `json:"latency_ms"`
	Seed           int64           `json:"seed"`
	Uptime         float64         `json:"uptime_seconds"`
	MeanDeliveryMS float64         `json:"mean_delivery_ms"`
	Delivered      uint64          `json:"delivered"`
	Pending        int             `json:"pending"`
}

func (m *manager) snapshot() snapshot {
	m.op.Lock()
	defer m.op.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	s := snapshot{Nodes: []nodeSnapshot{}, Links: []linkSnapshot{}, Jobs: []job{}, Events: []deliveryEvent{}, Seed: m.seed, LatencyMS: m.latency.Milliseconds(), Uptime: time.Since(m.started).Seconds()}
	for _, n := range m.nodes {
		blobs, size, prefixes := n.store.inventory()
		addresses := []string{}
		addressStreams := map[string]string{}
		for _, a := range n.addresses {
			addresses = append(addresses, a.String())
			addressStreams[a.String()] = a.StreamID().Hex()
		}
		s.Nodes = append(s.Nodes, nodeSnapshot{PushDuplicates: n.stats.pushDuplicates.Load(), RepeatedResponses: n.stats.repeatedResponses.Load(), NewImports: n.stats.newImports.Load(), AddressStreams: addressStreams, ID: n.id, Config: n.config, Addresses: addresses, Coverage: n.shards.Coverage(), Blobs: blobs, Bytes: size, Prefixes: prefixes, SentBlobs: n.stats.sentBlobs.Load(), ReceivedBlobs: n.stats.receivedBlobs.Load(), Duplicates: n.stats.duplicates.Load(), SentMessages: n.stats.sentMessages.Load(), ReceivedMessages: n.stats.receivedMessages.Load(), DeliveredMessages: n.stats.deliveredMessages.Load(), FailedMessages: n.stats.failedMessages.Load()})
	}
	slices.SortFunc(s.Nodes, func(a, b nodeSnapshot) int { return strings.Compare(string(a.ID), string(b.ID)) })
	for _, l := range m.links {
		s.Links = append(s.Links, l.snapshot())
	}
	slices.SortFunc(s.Links, func(a, b linkSnapshot) int {
		return strings.Compare(string(a.A)+"/"+string(a.B), string(b.A)+"/"+string(b.B))
	})
	for _, j := range m.jobs {
		s.Jobs = append(s.Jobs, *j)
	}
	slices.SortFunc(s.Jobs, func(a, b job) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	m.tracker.mu.Lock()
	defer m.tracker.mu.Unlock()
	s.Events = append(s.Events, m.tracker.events...)
	s.Delivered = m.tracker.delivered
	s.Sent = m.tracker.sent
	if s.Delivered > 0 {
		s.MeanDeliveryMS = float64(m.tracker.totalDelay) / float64(time.Millisecond) / float64(s.Delivered)
	}
	for _, msg := range m.tracker.messages {
		if !msg.delivered {
			s.Pending++
		}
	}
	return s
}
