package config

import (
	"context"
	"fmt"
	"hash/crc64"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

const configRetentionWindow = 40 * 24 * time.Hour

var configHashTable = crc64.MakeTable(crc64.ISO)

// ManagerStorage is the small persistence boundary used by ConfigManager.
// The manager owns validation, ordering, deduplication, and retention policy.
type ManagerStorage interface {
	ListConfigRecords(ctx context.Context) ([]proto.ConfigRecord, error)
	InsertConfigRecord(ctx context.Context, record proto.ConfigRecord, config proto.ConfigRuntime) error
	DeleteConfigRecordsBeforeSeqNo(ctx context.Context, seqNo uint64) error
}

// ConfigManager keeps the signed config timeline in memory.
// It serves raw records to sync sources and active configs to validators.
type ConfigManager struct {
	storage ManagerStorage
	now     func() time.Time

	mu      sync.Mutex
	records []managedRecord
	known   map[uint64]struct{}
	active  int
	timer   *time.Timer
}

type managedRecord struct {
	record proto.ConfigRecord
	config proto.ConfigRuntime
}

// NewConfigManager loads all stored configs, validates them, and initializes
// the active config pointer and future activation timer.
func NewConfigManager(ctx context.Context, storage ManagerStorage) (*ConfigManager, error) {
	return newConfigManager(ctx, storage, time.Now)
}

// newConfigManager is the testable constructor; callers should use
// NewConfigManager so the manager follows wall-clock time.
func newConfigManager(ctx context.Context, storage ManagerStorage, now func() time.Time) (*ConfigManager, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if storage == nil {
		panic("config manager storage must not be nil")
	}
	if now == nil {
		panic("config manager clock must not be nil")
	}
	records, err := storage.ListConfigRecords(ctx)
	if err != nil {
		return nil, err
	}
	managed, known, err := parseManagedRecords(records)
	if err != nil {
		return nil, err
	}
	m := &ConfigManager{
		storage: storage,
		now:     now,
		records: managed,
		known:   known,
		active:  -1,
	}
	if err := m.recomputeLocked(ctx, now().UTC()); err != nil {
		return nil, err
	}
	m.scheduleNextLocked()
	return m, nil
}

// Records returns all retained config records as signed binary blobs.
// The returned records are clones and can be used directly in sync responses.
func (m *ConfigManager) Records() []proto.ConfigRecord {
	m.mu.Lock()
	defer m.mu.Unlock()

	out := make([]proto.ConfigRecord, 0, len(m.records))
	for _, record := range m.records {
		out = append(out, record.record)
	}
	return out
}

// ConfigAtUnix returns the config that was active at unixTimestamp.
// It searches backward from the current active config for historical blob checks.
func (m *ConfigManager) ConfigAtUnix(unixTimestamp int64) (proto.ConfigRuntime, error) {
	at := time.Unix(unixTimestamp, 0).UTC()

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.active >= 0 && !at.Before(m.records[m.active].config.ActiveFrom) {
		return m.records[m.active].config, nil
	}
	start := len(m.records) - 1
	if m.active >= 0 {
		start = m.active - 1
	}
	for idx := start; idx >= 0; idx-- {
		if !at.Before(m.records[idx].config.ActiveFrom) {
			return m.records[idx].config, nil
		}
	}
	return proto.ConfigRuntime{}, fmt.Errorf("active config not found for unix timestamp %d", unixTimestamp)
}

// AddRecord validates and stores a new config record.
// Known blobs are ignored, while duplicate seqno or broken timeline ordering is rejected.
func (m *ConfigManager) AddRecord(ctx context.Context, record proto.ConfigRecord) error {
	if ctx == nil {
		ctx = context.Background()
	}
	hash := hashConfigRecord(record)

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.known[hash]; ok {
		return nil
	}
	config, err := ParseRecord(record)
	if err != nil {
		return err
	}
	if config.ActiveFrom.Before(m.now().UTC().Add(-configRetentionWindow)) {
		return fmt.Errorf("config seqno %d activation time is older than retention window", config.SeqNo)
	}
	if config.SeqNo > math.MaxInt64 {
		return fmt.Errorf("config seqno %d overflows sqlite INTEGER", config.SeqNo)
	}

	idx := sort.Search(len(m.records), func(i int) bool {
		return m.records[i].config.SeqNo >= config.SeqNo
	})
	if idx < len(m.records) && m.records[idx].config.SeqNo == config.SeqNo {
		return fmt.Errorf("config seqno %d already exists", config.SeqNo)
	}
	if idx > 0 && !m.records[idx-1].config.ActiveFrom.Before(config.ActiveFrom) {
		return fmt.Errorf("config seqno %d activation time must be after previous config", config.SeqNo)
	}
	if idx < len(m.records) && !config.ActiveFrom.Before(m.records[idx].config.ActiveFrom) {
		return fmt.Errorf("config seqno %d activation time must be before next config", config.SeqNo)
	}

	if err := m.storage.InsertConfigRecord(ctx, record, config); err != nil {
		return err
	}
	managed := managedRecord{
		record: record.Clone(),
		config: config,
	}
	m.records = append(m.records, managedRecord{})
	copy(m.records[idx+1:], m.records[idx:])
	m.records[idx] = managed
	m.known[hash] = struct{}{}

	if err := m.recomputeLocked(ctx, m.now().UTC()); err != nil {
		return err
	}
	m.scheduleNextLocked()
	return nil
}

// parseManagedRecords validates stored records and sorts them by seqno.
// CRC64 is only a fast in-process duplicate filter; signatures remain authoritative.
func parseManagedRecords(records []proto.ConfigRecord) ([]managedRecord, map[uint64]struct{}, error) {
	out := make([]managedRecord, 0, len(records))
	known := make(map[uint64]struct{}, len(records))
	for _, record := range records {
		config, err := ParseRecord(record)
		if err != nil {
			return nil, nil, err
		}
		hash := hashConfigRecord(record)
		if _, ok := known[hash]; ok {
			continue
		}
		known[hash] = struct{}{}
		out = append(out, managedRecord{
			record: record.Clone(),
			config: config,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].config.SeqNo < out[j].config.SeqNo
	})
	for idx := 1; idx < len(out); idx++ {
		prev := out[idx-1].config
		current := out[idx].config
		if current.SeqNo == prev.SeqNo {
			return nil, nil, fmt.Errorf("duplicate config seqno %d", current.SeqNo)
		}
		if !prev.ActiveFrom.Before(current.ActiveFrom) {
			return nil, nil, fmt.Errorf("config seqno %d activation time must be after seqno %d", current.SeqNo, prev.SeqNo)
		}
	}
	return out, known, nil
}

// recomputeLocked refreshes the active index for now and applies retention.
// The caller must hold m.mu.
func (m *ConfigManager) recomputeLocked(ctx context.Context, now time.Time) error {
	m.active = -1
	for idx := range m.records {
		if m.records[idx].config.ActiveFrom.After(now) {
			break
		}
		m.active = idx
	}
	return m.pruneLocked(ctx, now)
}

// pruneLocked keeps the newest config whose activation is older than the
// retention window and deletes only configs before it.
func (m *ConfigManager) pruneLocked(ctx context.Context, now time.Time) error {
	keepFrom := 0
	for idx, record := range m.records {
		if now.Sub(record.config.ActiveFrom) > configRetentionWindow {
			keepFrom = idx
		}
	}
	if keepFrom == 0 {
		return nil
	}
	seqNo := m.records[keepFrom].config.SeqNo
	if err := m.storage.DeleteConfigRecordsBeforeSeqNo(ctx, seqNo); err != nil {
		return err
	}
	m.records = append([]managedRecord(nil), m.records[keepFrom:]...)
	m.active -= keepFrom
	if m.active < -1 {
		m.active = -1
	}
	return nil
}

// scheduleNextLocked arms a wakeup for the next future config activation.
// Re-arming stops the previous timer so only one activation callback exists.
func (m *ConfigManager) scheduleNextLocked() {
	if m.timer != nil {
		m.timer.Stop()
		m.timer = nil
	}
	next := m.active + 1
	if next < 0 {
		next = 0
	}
	if next >= len(m.records) {
		return
	}
	wait := time.Until(m.records[next].config.ActiveFrom)
	if wait < 0 {
		wait = 0
	}
	m.timer = time.AfterFunc(wait, m.activateDueConfigs)
}

// activateDueConfigs is the timer callback that advances active config state.
// Storage errors during background pruning are ignored and retried later.
func (m *ConfigManager) activateDueConfigs() {
	m.mu.Lock()
	defer m.mu.Unlock()
	_ = m.recomputeLocked(context.Background(), m.now().UTC())
	m.scheduleNextLocked()
}

// hashConfigRecord returns a compact process-local key for quick known-blob checks.
// It is not used as a trust boundary.
func hashConfigRecord(record proto.ConfigRecord) uint64 {
	return crc64.Checksum(record.Bytes(), configHashTable)
}
