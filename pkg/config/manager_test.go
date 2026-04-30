package config

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

const testAdminPrivateKeyHex = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0fd9bf2148748a85c89da5aad8ee0b0fc2d105fd39d41a4c796536354f0ae2900c"
const testPowModulusHex = "dff91e2d2fe04b05c94cd448db087c86c1e8a3aa27147cc6a6a29bfb3dad8d85b24e4a4cc2a1a06531603f15f5a41d52b63a53a6d60d647faeb169a12e78d900f22c14bb32e18ab9d99d37403c1860d5b84c6fc0b53b462b9ef193762a84efe6872f72348e210e0584d521a26ee9f983473e2feefe1ff5470abf0f13ea3e8bbd"

func TestManagerSortsRecordsAndFindsHistoricalConfig(t *testing.T) {
	now := time.Date(2026, time.January, 10, 0, 0, 0, 0, time.UTC)
	storage := &memoryConfigStorage{
		records: []proto.ConfigRecord{
			mustBuildConfigRecord(t, 3, time.Date(2026, time.January, 3, 0, 0, 0, 0, time.UTC)),
			mustBuildConfigRecord(t, 1, time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)),
			mustBuildConfigRecord(t, 2, time.Date(2026, time.January, 2, 0, 0, 0, 0, time.UTC)),
		},
	}

	manager, err := newConfigManager(context.Background(), storage, func() time.Time { return now })
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	if got := seqNos(t, manager.Records()); !equalUint64s(got, []uint64{1, 2, 3}) {
		t.Fatalf("actual seqnos = %v, want [1 2 3]", got)
	}
	current, err := manager.ConfigAtUnix(now.Unix())
	if err != nil {
		t.Fatalf("current config: %v", err)
	}
	if current.SeqNo != 3 {
		t.Fatalf("current seqno = %d, want 3", current.SeqNo)
	}
	historical, err := manager.ConfigAtUnix(time.Date(2026, time.January, 2, 12, 0, 0, 0, time.UTC).Unix())
	if err != nil {
		t.Fatalf("historical config: %v", err)
	}
	if historical.SeqNo != 2 {
		t.Fatalf("historical seqno = %d, want 2", historical.SeqNo)
	}
}

func TestManagerPrunesRecordsOlderThanRetentionWindow(t *testing.T) {
	now := time.Date(2026, time.January, 10, 0, 0, 0, 0, time.UTC)
	storage := &memoryConfigStorage{
		records: []proto.ConfigRecord{
			mustBuildConfigRecord(t, 1, time.Date(2025, time.November, 1, 0, 0, 0, 0, time.UTC)),
			mustBuildConfigRecord(t, 2, time.Date(2025, time.November, 20, 0, 0, 0, 0, time.UTC)),
			mustBuildConfigRecord(t, 3, time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)),
		},
	}

	manager, err := newConfigManager(context.Background(), storage, func() time.Time { return now })
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	if got := seqNos(t, manager.Records()); !equalUint64s(got, []uint64{2, 3}) {
		t.Fatalf("actual seqnos after prune = %v, want [2 3]", got)
	}
	if !equalUint64s(storage.deletedBefore, []uint64{2}) {
		t.Fatalf("deleted before seqnos = %v, want [2]", storage.deletedBefore)
	}
}

func TestManagerAddRecordIgnoresKnownRecordAndRejectsExpiredRecord(t *testing.T) {
	now := time.Date(2026, time.January, 10, 0, 0, 0, 0, time.UTC)
	initial := mustBuildConfigRecord(t, 1, time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	added := mustBuildConfigRecord(t, 2, time.Date(2026, time.January, 11, 0, 0, 0, 0, time.UTC))
	expired := mustBuildConfigRecord(t, 3, now.Add(-configRetentionWindow-time.Second))
	storage := &memoryConfigStorage{records: []proto.ConfigRecord{initial}}

	manager, err := newConfigManager(context.Background(), storage, func() time.Time { return now })
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	if err := manager.AddRecord(context.Background(), initial); err != nil {
		t.Fatalf("add known config: %v", err)
	}
	if len(storage.inserted) != 0 {
		t.Fatalf("known config inserted %d times, want 0", len(storage.inserted))
	}
	if err := manager.AddRecord(context.Background(), added); err != nil {
		t.Fatalf("add new config: %v", err)
	}
	if len(storage.inserted) != 1 {
		t.Fatalf("inserted count = %d, want 1", len(storage.inserted))
	}
	if err := manager.AddRecord(context.Background(), expired); err == nil {
		t.Fatal("expected expired config error")
	}
	if len(storage.inserted) != 1 {
		t.Fatalf("expired config changed inserted count to %d, want 1", len(storage.inserted))
	}
}

type memoryConfigStorage struct {
	records       []proto.ConfigRecord
	inserted      []proto.ConfigRecord
	deletedBefore []uint64
}

func (s *memoryConfigStorage) ListConfigRecords(context.Context) ([]proto.ConfigRecord, error) {
	out := make([]proto.ConfigRecord, 0, len(s.records))
	for _, record := range s.records {
		out = append(out, record.Clone())
	}
	return out, nil
}

func (s *memoryConfigStorage) InsertConfigRecord(_ context.Context, record proto.ConfigRecord, _ proto.ConfigRuntime) error {
	s.inserted = append(s.inserted, record.Clone())
	s.records = append(s.records, record.Clone())
	return nil
}

func (s *memoryConfigStorage) DeleteConfigRecordsBeforeSeqNo(_ context.Context, seqNo uint64) error {
	s.deletedBefore = append(s.deletedBefore, seqNo)
	kept := s.records[:0]
	for _, record := range s.records {
		config, err := ParseRecord(record)
		if err == nil && config.SeqNo >= seqNo {
			kept = append(kept, record)
		}
	}
	s.records = kept
	return nil
}

func mustBuildConfigRecord(t *testing.T, seqNo uint64, activeFrom time.Time) proto.ConfigRecord {
	t.Helper()

	privateKey, err := hex.DecodeString(testAdminPrivateKeyHex)
	if err != nil {
		t.Fatalf("decode private key: %v", err)
	}
	payload, err := proto.BuildConfigV1Payload(proto.ConfigV1Core{
		SeqNo:           seqNo,
		ActiveFrom:      activeFrom,
		PowBaseTarget:   1000,
		PowScaleDivisor: 7373,
		PowModulus:      mustParsePowModulus(t, testPowModulusHex),
	}, privateKey)
	if err != nil {
		t.Fatalf("build config payload: %v", err)
	}
	payloadBytes, err := payload.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal config payload: %v", err)
	}
	record, err := proto.BuildConfigRecord(RecordVersionV1, payloadBytes)
	if err != nil {
		t.Fatalf("build config record: %v", err)
	}
	return record
}

func mustParsePowModulus(t *testing.T, value string) [proto.PowModulusSize]byte {
	t.Helper()
	raw, err := hex.DecodeString(value)
	if err != nil {
		t.Fatalf("decode pow modulus: %v", err)
	}
	var out [proto.PowModulusSize]byte
	copy(out[:], raw)
	return out
}

func seqNos(t *testing.T, records []proto.ConfigRecord) []uint64 {
	t.Helper()
	out := make([]uint64, 0, len(records))
	for _, record := range records {
		config, err := ParseRecord(record)
		if err != nil {
			t.Fatalf("parse config record: %v", err)
		}
		out = append(out, config.SeqNo)
	}
	return out
}

func equalUint64s(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for idx := range a {
		if a[idx] != b[idx] {
			return false
		}
	}
	return true
}
