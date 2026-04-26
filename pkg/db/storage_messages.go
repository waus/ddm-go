package db

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func scanMessage(scan rowScanFunc, scanLabel string) (model.Message, error) {
	var (
		rawID         []byte
		message       model.Message
		createdAt     string
		updatedAt     string
		expiresAt     string
		isRead        int64
		reliable      int64
		payloadTypeDB int64
	)
	if err := scan(
		&rawID,
		&message.SenderAddress,
		&message.RecipientAddress,
		&createdAt,
		&updatedAt,
		&expiresAt,
		&isRead,
		&message.TTLSeconds,
		&payloadTypeDB,
		&message.Payload,
		&message.State,
		&reliable,
	); err != nil {
		return model.Message{}, fmt.Errorf("%s: %w", scanLabel, err)
	}
	parsedID, err := uuid.FromBytes(rawID)
	if err != nil {
		return model.Message{}, fmt.Errorf("parse message id: %w", err)
	}
	message.ID = parsedID
	if payloadTypeDB < 0 || payloadTypeDB > 255 {
		return model.Message{}, fmt.Errorf("message payload type out of range: %d", payloadTypeDB)
	}
	message.PayloadType = proto.MessageType(payloadTypeDB)
	parsedCreatedAt, err := parseStoredTime(createdAt, "message created_at")
	if err != nil {
		return model.Message{}, err
	}
	parsedUpdatedAt, err := parseStoredTime(updatedAt, "message updated_at")
	if err != nil {
		return model.Message{}, err
	}
	parsedExpiresAt, err := parseStoredTime(expiresAt, "message expires_at")
	if err != nil {
		return model.Message{}, err
	}
	message.CreatedAt = parsedCreatedAt
	message.UpdatedAt = parsedUpdatedAt
	message.ExpiresAt = parsedExpiresAt
	message.IsRead = isRead != 0
	message.ReliableDelivery = reliable != 0
	recipientAddress, err := proto.ParseAddress(message.RecipientAddress)
	if err != nil {
		return model.Message{}, fmt.Errorf("parse message recipient address: %w", err)
	}
	message.StreamID = recipientAddress.StreamID()
	return message, nil
}

func sqliteBool(value bool) int64 {
	if value {
		return 1
	}
	return 0
}

func (s *Storage) InsertMessage(ctx context.Context, message model.Message) error {
	if message.UpdatedAt.IsZero() {
		message.UpdatedAt = message.CreatedAt
	}
	const q = `
	INSERT INTO messages(
		id, sender_address, recipient_address, created_at, updated_at, expires_at, is_read, ttl_seconds,
		payload_type, payload, state, reliable_delivery
	)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
	`
	if _, err := s.db.ExecContext(
		ctx,
		q,
		message.ID[:],
		message.SenderAddress,
		message.RecipientAddress,
		message.CreatedAt.UTC().Format(timeLayoutRFC9),
		message.UpdatedAt.UTC().Format(timeLayoutRFC9),
		message.ExpiresAt.UTC().Format(timeLayoutRFC9),
		sqliteBool(message.IsRead),
		message.TTLSeconds,
		message.PayloadType,
		message.Payload,
		message.State,
		sqliteBool(message.ReliableDelivery),
	); err != nil {
		return fmt.Errorf("insert message: %w", err)
	}
	return nil
}

func (s *Storage) UpdateMessageState(ctx context.Context, messageID uuid.UUID, state string) error {
	const q = `UPDATE messages SET state = ?, updated_at = ? WHERE id = ?;`
	if _, err := s.db.ExecContext(ctx, q, state, time.Now().UTC().Format(timeLayoutRFC9), messageID[:]); err != nil {
		return fmt.Errorf("update message state: %w", err)
	}
	return nil
}

func (s *Storage) UpdateMessageExpiry(ctx context.Context, messageID uuid.UUID, expiresAt time.Time, updatedAt time.Time) error {
	const q = `UPDATE messages SET expires_at = ?, updated_at = ? WHERE id = ?;`
	if _, err := s.db.ExecContext(
		ctx,
		q,
		expiresAt.UTC().Format(timeLayoutRFC9),
		updatedAt.UTC().Format(timeLayoutRFC9),
		messageID[:],
	); err != nil {
		return fmt.Errorf("update message expiry: %w", err)
	}
	return nil
}

func (s *Storage) MarkMessageReliableDelivery(ctx context.Context, messageID uuid.UUID) error {
	const q = `UPDATE messages SET reliable_delivery = 1 WHERE id = ?;`
	if _, err := s.db.ExecContext(ctx, q, messageID[:]); err != nil {
		return fmt.Errorf("mark message reliable delivery: %w", err)
	}
	return nil
}

func (s *Storage) MarkMessageRead(ctx context.Context, messageID uuid.UUID) error {
	const q = `UPDATE messages SET is_read = 1 WHERE id = ?;`
	if _, err := s.db.ExecContext(ctx, q, messageID[:]); err != nil {
		return fmt.Errorf("mark message read: %w", err)
	}
	return nil
}

func (s *Storage) GetMessageByID(ctx context.Context, messageID uuid.UUID) (*model.Message, error) {
	const q = `
	SELECT
		id, sender_address, recipient_address, created_at, updated_at, expires_at, is_read, ttl_seconds,
		payload_type, payload, state, reliable_delivery
	FROM messages
	WHERE id = ?;
	`
	message, err := scanMessage(s.db.QueryRowContext(ctx, q, messageID[:]).Scan, "get message by id")
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &message, nil
}

func (s *Storage) ListMessagesByState(ctx context.Context, state string) ([]model.Message, error) {
	const q = `
	SELECT
		id, sender_address, recipient_address, created_at, updated_at, expires_at, is_read, ttl_seconds,
		payload_type, payload, state, reliable_delivery
	FROM messages
	WHERE state = ?
	ORDER BY created_at ASC, id ASC;
	`
	rows, err := s.db.QueryContext(ctx, q, state)
	if err != nil {
		return nil, fmt.Errorf("query messages by state: %w", err)
	}
	defer rows.Close()

	out := make([]model.Message, 0)
	for rows.Next() {
		message, err := scanMessage(rows.Scan, "scan message by state")
		if err != nil {
			return nil, err
		}
		out = append(out, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate messages by state: %w", err)
	}
	return out, nil
}

func (s *Storage) ListExpiredReliablePowSyncedMessages(ctx context.Context, now time.Time) ([]model.Message, error) {
	const q = `
	SELECT
		id, sender_address, recipient_address, created_at, updated_at, expires_at, is_read, ttl_seconds,
		payload_type, payload, state, reliable_delivery
	FROM messages
	WHERE state = ? AND reliable_delivery != 0 AND expires_at < ?
	ORDER BY updated_at ASC, id ASC;
	`
	rows, err := s.db.QueryContext(ctx, q, model.MessageStatePowSynced, now.UTC().Format(timeLayoutRFC9))
	if err != nil {
		return nil, fmt.Errorf("query expired reliable pow synced messages: %w", err)
	}
	defer rows.Close()

	out := make([]model.Message, 0)
	for rows.Next() {
		message, err := scanMessage(rows.Scan, "scan expired reliable pow synced message")
		if err != nil {
			return nil, err
		}
		out = append(out, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate expired reliable pow synced messages: %w", err)
	}
	return out, nil
}

func (s *Storage) ListMessages(ctx context.Context) ([]model.Message, error) {
	const q = `
	SELECT
		id, sender_address, recipient_address, created_at, updated_at, expires_at, is_read, ttl_seconds,
		payload_type, payload, state, reliable_delivery
	FROM messages
	ORDER BY created_at ASC;
	`
	rows, err := s.db.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query messages: %w", err)
	}
	defer rows.Close()

	var out []model.Message
	for rows.Next() {
		message, err := scanMessage(rows.Scan, "scan message")
		if err != nil {
			return nil, err
		}
		out = append(out, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate messages: %w", err)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return bytes.Compare(out[i].ID[:], out[j].ID[:]) < 0
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

func (s *Storage) ListMessagesByRecipientAddress(ctx context.Context, address string) ([]model.Message, error) {
	return s.listMessagesByAddress(ctx, "recipient_address", address, "query messages by recipient")
}

func (s *Storage) ListMessagesBySenderAddress(ctx context.Context, address string) ([]model.Message, error) {
	return s.listMessagesByAddress(ctx, "sender_address", address, "query messages by sender")
}

func (s *Storage) CountMessagesByRecipientAddress(ctx context.Context, address string) (int, error) {
	return s.countMessagesByAddress(ctx, "recipient_address", address, "count messages by recipient")
}

func (s *Storage) CountMessagesBySenderAddress(ctx context.Context, address string) (int, error) {
	return s.countMessagesByAddress(ctx, "sender_address", address, "count messages by sender")
}

func (s *Storage) listMessagesByAddress(
	ctx context.Context,
	column string,
	address string,
	operation string,
) ([]model.Message, error) {
	columnName, err := validateMessageAddressColumn(column)
	if err != nil {
		return nil, err
	}
	const selectPrefix = `
	SELECT
		id, sender_address, recipient_address, created_at, updated_at, expires_at, is_read, ttl_seconds,
		payload_type, payload, state, reliable_delivery
	FROM messages
	WHERE `
	const selectSuffix = `
	ORDER BY updated_at DESC, id DESC;
	`
	rows, err := s.db.QueryContext(ctx, selectPrefix+columnName+` = ?`+selectSuffix, strings.TrimSpace(address))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", operation, err)
	}
	defer rows.Close()

	out := make([]model.Message, 0)
	for rows.Next() {
		message, err := scanMessage(rows.Scan, operation)
		if err != nil {
			return nil, err
		}
		out = append(out, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate %s: %w", operation, err)
	}
	return out, nil
}

func (s *Storage) countMessagesByAddress(
	ctx context.Context,
	column string,
	address string,
	operation string,
) (int, error) {
	columnName, err := validateMessageAddressColumn(column)
	if err != nil {
		return 0, err
	}
	const countPrefix = `SELECT COUNT(*) FROM messages WHERE `
	var count int
	if err := s.db.QueryRowContext(ctx, countPrefix+columnName+` = ?`, strings.TrimSpace(address)).Scan(&count); err != nil {
		return 0, fmt.Errorf("%s: %w", operation, err)
	}
	return count, nil
}

func validateMessageAddressColumn(column string) (string, error) {
	switch column {
	case "sender_address", "recipient_address":
		return column, nil
	default:
		return "", fmt.Errorf("unsupported message address column %q", column)
	}
}
