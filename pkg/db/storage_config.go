package db

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"

	configpkg "github.com/waus/ddm-go/pkg/config"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func (s *Storage) ensureDefaultConfigRecord(ctx context.Context) error {
	record := defaultConfigRecord
	const seedQ = `
	INSERT INTO config(seqno, active_from, version, payload, created_at)
	SELECT ?, ?, ?, ?, ?
	WHERE NOT EXISTS (SELECT 1 FROM config);
	`
	if _, err := s.db.ExecContext(
		ctx,
		seedQ,
		int64(record.SeqNo),
		record.ActiveFrom.UTC().Format(timeLayoutRFC9),
		int64(record.Record.Version),
		record.Record.Payload,
		time.Now().UTC().Format(timeLayoutRFC9),
	); err != nil {
		return fmt.Errorf("seed default config record: %w", err)
	}
	return nil
}

func (s *Storage) UpsertConfigRecord(ctx context.Context, record model.StoredConfigRecord) error {
	cfgRecord, err := validateStoredConfigRecord(record)
	if err != nil {
		return err
	}
	const q = `
	INSERT INTO config(seqno, active_from, version, payload, created_at)
	VALUES(?, ?, ?, ?, ?)
	ON CONFLICT(seqno) DO UPDATE SET
		active_from = excluded.active_from,
		version = excluded.version,
		payload = excluded.payload;
	`
	now := time.Now().UTC().Format(timeLayoutRFC9)
	if _, err := s.db.ExecContext(
		ctx,
		q,
		int64(record.SeqNo),
		record.ActiveFrom.UTC().Format(timeLayoutRFC9),
		int64(cfgRecord.Version),
		cfgRecord.Payload,
		now,
	); err != nil {
		return fmt.Errorf("upsert config record seqno %d: %w", record.SeqNo, err)
	}
	return nil
}

func validateStoredConfigRecord(record model.StoredConfigRecord) (proto.ConfigRecord, error) {
	if record.SeqNo > math.MaxInt64 {
		return proto.ConfigRecord{}, fmt.Errorf("seqno %d overflows sqlite INTEGER", record.SeqNo)
	}
	if record.ActiveFrom.IsZero() {
		return proto.ConfigRecord{}, fmt.Errorf("active_from must not be zero")
	}
	if len(record.Record.Payload) == 0 {
		return proto.ConfigRecord{}, fmt.Errorf("config payload must not be empty")
	}
	cfgRecord := proto.ConfigRecord{
		Version: record.Record.Version,
		Payload: record.Record.Payload,
	}
	if err := configpkg.ValidateRecord(cfgRecord); err != nil {
		return proto.ConfigRecord{}, fmt.Errorf("validate config record: %w", err)
	}
	payloadSeqNo, payloadActiveFrom, err := configpkg.Metadata(cfgRecord)
	if err != nil {
		return proto.ConfigRecord{}, fmt.Errorf("extract config metadata: %w", err)
	}
	if payloadSeqNo != record.SeqNo {
		return proto.ConfigRecord{}, fmt.Errorf("config seqno mismatch: payload=%d arg=%d", payloadSeqNo, record.SeqNo)
	}
	if !payloadActiveFrom.Equal(record.ActiveFrom.UTC()) {
		return proto.ConfigRecord{}, fmt.Errorf(
			"config active_from mismatch: payload=%s arg=%s",
			payloadActiveFrom.UTC().Format(timeLayoutRFC9),
			record.ActiveFrom.UTC().Format(timeLayoutRFC9),
		)
	}
	return cfgRecord, nil
}

func (s *Storage) ListConfigRecords(ctx context.Context) ([]model.StoredConfigRecord, error) {
	const q = `
	SELECT seqno, active_from, version, payload
	FROM config
	ORDER BY seqno ASC;
	`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query config records: %w", err)
	}
	defer rows.Close()

	out := make([]model.StoredConfigRecord, 0)
	for rows.Next() {
		record, err := scanStoredConfigRecord(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate config records: %w", err)
	}
	return out, nil
}

func (s *Storage) GetActiveConfigRecord(ctx context.Context, now time.Time) (*model.StoredConfigRecord, error) {
	const q = `
	SELECT seqno, active_from, version, payload
	FROM config
	WHERE active_from <= ?
	ORDER BY seqno DESC
	LIMIT 1;
	`
	row := s.db.QueryRowContext(ctx, q, now.UTC().Format(timeLayoutRFC9))
	record, err := scanStoredConfigRecord(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &record, nil
}

func scanStoredConfigRecord(scan func(dest ...any) error) (model.StoredConfigRecord, error) {
	var (
		seqNoRaw      int64
		activeFromRaw string
		versionRaw    int64
		payload       []byte
	)
	if err := scan(&seqNoRaw, &activeFromRaw, &versionRaw, &payload); err != nil {
		return model.StoredConfigRecord{}, fmt.Errorf("scan config record: %w", err)
	}
	if seqNoRaw < 0 {
		return model.StoredConfigRecord{}, fmt.Errorf("config seqno must be >= 0, got %d", seqNoRaw)
	}
	if versionRaw < 0 || versionRaw > math.MaxUint8 {
		return model.StoredConfigRecord{}, fmt.Errorf("config version must be in [0..255], got %d", versionRaw)
	}
	activeFrom, err := time.Parse(timeLayoutRFC9, activeFromRaw)
	if err != nil {
		return model.StoredConfigRecord{}, fmt.Errorf("parse config active_from: %w", err)
	}
	return model.StoredConfigRecord{
		SeqNo:      uint64(seqNoRaw),
		ActiveFrom: activeFrom.UTC(),
		Record: model.ConfigRecord{
			Version: uint8(versionRaw),
			Payload: append([]byte(nil), payload...),
		},
	}, nil
}

func mustBuildDefaultConfigRecord() model.StoredConfigRecord {
	record := proto.ConfigRecord{
		Version: configpkg.RecordVersionV1,
		Payload: mustDecodeHex(
			"d28443a10127a058918519076f1a659431801903e8191ccd5880dff91e2d2fe04b05c94cd448db087c86c1e8a3aa27147cc6a6a29bfb3dad8d85b24e4a4cc2a1a06531603f15f5a41d52b63a53a6d60d647faeb169a12e78d900f22c14bb32e18ab9d99d37403c1860d5b84c6fc0b53b462b9ef193762a84efe6872f72348e210e0584d521a26ee9f983473e2feefe1ff5470abf0f13ea3e8bbd58409fa95a44b0ef9f2ba30a0f389896696ae602067f7f4235afd0e0ec9a269f6071b2e0fe5b01be5f9fd6ce1a29a86b65f45524c44c11d85fbf14609ee04c2cdc06",
		),
	}
	if err := configpkg.ValidateRecord(record); err != nil {
		panic(fmt.Sprintf("invalid default config record payload: %v", err))
	}
	seqNo, activeFrom, err := configpkg.Metadata(record)
	if err != nil {
		panic(fmt.Sprintf("extract default config metadata: %v", err))
	}
	stored := model.StoredConfigRecord{
		SeqNo:      seqNo,
		ActiveFrom: activeFrom.UTC(),
		Record: model.ConfigRecord{
			Version: record.Version,
			Payload: append([]byte(nil), record.Payload...),
		},
	}
	if _, err := validateStoredConfigRecord(stored); err != nil {
		panic(fmt.Sprintf("validate built-in default config record: %v", err))
	}
	return stored
}

func mustDecodeHex(value string) []byte {
	raw, err := hex.DecodeString(value)
	if err != nil {
		panic(fmt.Sprintf("decode hex: %v", err))
	}
	return raw
}
