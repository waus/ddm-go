package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/model"
)

func scanContact(scan rowScanFunc, scanLabel string) (model.Contact, error) {
	var (
		contact   model.Contact
		approved  int64
		createdAt string
		updatedAt string
	)
	if err := scan(
		&contact.ID,
		&contact.Address,
		&contact.Account,
		&contact.Name,
		&approved,
		&contact.LastDeliveryTime,
		&contact.Trust,
		&createdAt,
		&updatedAt,
	); err != nil {
		return model.Contact{}, fmt.Errorf("%s: %w", scanLabel, err)
	}
	parsedCreatedAt, err := parseStoredTime(createdAt, "contact created_at")
	if err != nil {
		return model.Contact{}, err
	}
	parsedUpdatedAt, err := parseStoredTime(updatedAt, "contact updated_at")
	if err != nil {
		return model.Contact{}, err
	}
	contact.Approved = approved != 0
	contact.CreatedAt = parsedCreatedAt
	contact.UpdatedAt = parsedUpdatedAt
	return contact, nil
}

func (s *Storage) UpsertContact(ctx context.Context, contact model.Contact) (*model.Contact, error) {
	contact.Address = strings.TrimSpace(contact.Address)
	if contact.Address == "" {
		return nil, fmt.Errorf("contact address must not be empty")
	}
	contact.Account = strings.TrimSpace(contact.Account)
	if contact.Account == "" {
		return nil, fmt.Errorf("contact account must not be empty")
	}
	contact.Name = strings.TrimSpace(contact.Name)
	if contact.LastDeliveryTime == "" {
		contact.LastDeliveryTime = ""
	}
	now := time.Now().UTC()
	if contact.CreatedAt.IsZero() {
		contact.CreatedAt = now
	} else {
		contact.CreatedAt = contact.CreatedAt.UTC()
	}
	if contact.UpdatedAt.IsZero() {
		contact.UpdatedAt = now
	} else {
		contact.UpdatedAt = contact.UpdatedAt.UTC()
	}

	const q = `
	INSERT INTO contacts(address, account, name, approved, last_delivery_time, trust, created_at, updated_at)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(address, account) DO UPDATE SET
		name = CASE WHEN excluded.approved != 0 THEN excluded.name ELSE contacts.name END,
		approved = CASE WHEN excluded.approved != 0 THEN 1 ELSE contacts.approved END,
		updated_at = CASE WHEN excluded.approved != 0 THEN excluded.updated_at ELSE contacts.updated_at END;
	`
	if _, err := s.db.ExecContext(
		ctx,
		q,
		contact.Address,
		contact.Account,
		contact.Name,
		sqliteBool(contact.Approved),
		contact.LastDeliveryTime,
		contact.Trust,
		contact.CreatedAt.Format(timeLayoutRFC9),
		contact.UpdatedAt.Format(timeLayoutRFC9),
	); err != nil {
		return nil, fmt.Errorf("upsert contact: %w", err)
	}
	return s.GetContact(ctx, contact.Account, contact.Address)
}

func (s *Storage) GetContact(ctx context.Context, account string, address string) (*model.Contact, error) {
	const q = `
	SELECT id, address, account, name, approved, last_delivery_time, trust, created_at, updated_at
	FROM contacts
	WHERE account = ? AND address = ?;
	`
	contact, err := scanContact(
		s.db.QueryRowContext(ctx, q, strings.TrimSpace(account), strings.TrimSpace(address)).Scan,
		"get contact",
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &contact, nil
}

func (s *Storage) ListContacts(ctx context.Context, account string) ([]model.Contact, error) {
	const q = `
	SELECT id, address, account, name, approved, last_delivery_time, trust, created_at, updated_at
	FROM contacts
	WHERE account = ?
	ORDER BY name COLLATE NOCASE ASC, created_at ASC, id ASC;
	`
	rows, err := s.db.QueryContext(ctx, q, strings.TrimSpace(account))
	if err != nil {
		return nil, fmt.Errorf("query contacts: %w", err)
	}
	defer rows.Close()

	var contacts []model.Contact
	for rows.Next() {
		contact, err := scanContact(rows.Scan, "scan contact")
		if err != nil {
			return nil, err
		}
		contacts = append(contacts, contact)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate contacts: %w", err)
	}
	return contacts, nil
}
