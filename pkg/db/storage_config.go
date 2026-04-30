package db

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func (s *Storage) ListConfigRecords(ctx context.Context) ([]proto.ConfigRecord, error) {
	const q = `
	SELECT payload
	FROM config
	ORDER BY seqno ASC;
	`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query config records: %w", err)
	}
	defer rows.Close()

	out := make([]proto.ConfigRecord, 0)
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

func (s *Storage) InsertConfigRecord(ctx context.Context, record proto.ConfigRecord, config proto.ConfigRuntime) error {
	if config.SeqNo > math.MaxInt64 {
		return fmt.Errorf("config seqno %d overflows sqlite INTEGER", config.SeqNo)
	}
	const q = `
	INSERT INTO config(seqno, payload, created_at)
	VALUES(?, ?, ?);
	`
	if _, err := s.db.ExecContext(
		ctx,
		q,
		int64(config.SeqNo),
		record.Bytes(),
		time.Now().UTC().Format(timeLayoutRFC9),
	); err != nil {
		return fmt.Errorf("insert config record seqno %d: %w", config.SeqNo, err)
	}
	return nil
}

func (s *Storage) DeleteConfigRecordsBeforeSeqNo(ctx context.Context, seqNo uint64) error {
	if seqNo > math.MaxInt64 {
		return fmt.Errorf("config seqno %d overflows sqlite INTEGER", seqNo)
	}
	const q = `
	DELETE FROM config
	WHERE seqno < ?;
	`
	if _, err := s.db.ExecContext(ctx, q, int64(seqNo)); err != nil {
		return fmt.Errorf("delete config records before seqno %d: %w", seqNo, err)
	}
	return nil
}

func scanStoredConfigRecord(scan func(dest ...any) error) (proto.ConfigRecord, error) {
	var payload []byte
	if err := scan(&payload); err != nil {
		return proto.ConfigRecord{}, fmt.Errorf("scan config record: %w", err)
	}
	record, err := proto.ParseConfigRecord(payload)
	if err != nil {
		return proto.ConfigRecord{}, fmt.Errorf("parse config record: %w", err)
	}
	return record, nil
}
