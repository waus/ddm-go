package config

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

const productionConfigRecordHex = "8201d28443a10127a0588f85011a69f330321903e8191ccd5880dff91e2d2fe04b05c94cd448db087c86c1e8a3aa27147cc6a6a29bfb3dad8d85b24e4a4cc2a1a06531603f15f5a41d52b63a53a6d60d647faeb169a12e78d900f22c14bb32e18ab9d99d37403c1860d5b84c6fc0b53b462b9ef193762a84efe6872f72348e210e0584d521a26ee9f983473e2feefe1ff5470abf0f13ea3e8bbd5840ffaa7fc72e6934f9631e6c866d55e67ea917d861f5915f050774675436be471bb078e733e28662ffff6aed5e878b2b00ee027f2d377649dd7e1dea6db417360b"

func TestManagerLoadsProductionConfig(t *testing.T) {
	now := time.Date(2026, time.May, 1, 0, 0, 0, 0, time.UTC)
	storage := &memoryConfigStorage{
		records: []proto.ConfigRecord{mustProductionConfigRecord(t)},
	}

	manager, err := newConfigManager(context.Background(), storage, func() time.Time { return now })
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	if got := seqNos(t, manager.Records()); !equalUint64s(got, []uint64{1}) {
		t.Fatalf("actual seqnos = %v, want [1]", got)
	}
	current, err := manager.ConfigAtUnix(now.Unix())
	if err != nil {
		t.Fatalf("current config: %v", err)
	}
	if current.SeqNo != 1 {
		t.Fatalf("current seqno = %d, want 1", current.SeqNo)
	}
}

func TestManagerReturnsNoActiveConfigBeforeProductionActivation(t *testing.T) {
	now := time.Date(2026, time.April, 29, 0, 0, 0, 0, time.UTC)
	storage := &memoryConfigStorage{
		records: []proto.ConfigRecord{mustProductionConfigRecord(t)},
	}

	manager, err := newConfigManager(context.Background(), storage, func() time.Time { return now })
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	if _, err := manager.ConfigAtUnix(now.Unix()); err == nil {
		t.Fatal("expected no active config before production activation")
	}
}

func TestManagerAddRecordIgnoresKnownProductionConfig(t *testing.T) {
	now := time.Date(2026, time.May, 1, 0, 0, 0, 0, time.UTC)
	initial := mustProductionConfigRecord(t)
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

func mustProductionConfigRecord(t *testing.T) proto.ConfigRecord {
	t.Helper()
	raw, err := hex.DecodeString(productionConfigRecordHex)
	if err != nil {
		t.Fatalf("decode production config: %v", err)
	}
	record, err := proto.ParseConfigRecord(raw)
	if err != nil {
		t.Fatalf("parse production config: %v", err)
	}
	return record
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
