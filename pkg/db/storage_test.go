package db

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	configpkg "github.com/waus/ddm-go/pkg/config"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

func mustDecodeHex(value string) []byte {
	raw, err := hex.DecodeString(value)
	if err != nil {
		panic(fmt.Sprintf("decode hex: %v", err))
	}
	return raw
}

func mustBuildDefaultConfigRecord() proto.ConfigRecord {
	record, err := proto.ParseConfigRecord(mustDecodeHex(
		"8201d28443a10127a058918519076f1a659431801903e8191ccd5880dff91e2d2fe04b05c94cd448db087c86c1e8a3aa27147cc6a6a29bfb3dad8d85b24e4a4cc2a1a06531603f15f5a41d52b63a53a6d60d647faeb169a12e78d900f22c14bb32e18ab9d99d37403c1860d5b84c6fc0b53b462b9ef193762a84efe6872f72348e210e0584d521a26ee9f983473e2feefe1ff5470abf0f13ea3e8bbd58409fa95a44b0ef9f2ba30a0f389896696ae602067f7f4235afd0e0ec9a269f6071b2e0fe5b01be5f9fd6ce1a29a86b65f45524c44c11d85fbf14609ee04c2cdc06",
	))
	if err != nil {
		panic(fmt.Sprintf("parse default config record: %v", err))
	}
	config, err := configpkg.ParseRecord(record)
	if err != nil {
		panic(fmt.Sprintf("parse default config record: %v", err))
	}
	if config.SeqNo > math.MaxInt64 {
		panic(fmt.Sprintf("default config seqno %d overflows sqlite INTEGER", config.SeqNo))
	}
	if config.ActiveFrom.IsZero() {
		panic("default config active_from must not be zero")
	}
	return record.Clone()
}

func TestOpenStorageSeedsDefaultConfigRecordWhenTableIsEmpty(t *testing.T) {
	t.Parallel()

	dbPath := filepath.Join(t.TempDir(), FileName)
	storage, err := OpenStorage(dbPath)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	records, err := storage.ListConfigRecords(context.Background())
	if err != nil {
		t.Fatalf("list config records: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected exactly one seeded config record, got %d", len(records))
	}
	want := mustBuildDefaultConfigRecord()
	got := records[0]
	if !bytes.Equal(got, want) {
		t.Fatalf("seeded config blob mismatch")
	}
	var seqNo int64
	if err := storage.db.QueryRowContext(
		context.Background(),
		`SELECT seqno FROM config LIMIT 1;`,
	).Scan(&seqNo); err != nil {
		t.Fatalf("query seeded config seqno: %v", err)
	}
	if seqNo != 1903 {
		t.Fatalf("seeded config seqno = %d, want 1903", seqNo)
	}

	number, dirty, err := schemaVersion(context.Background(), storage.db)
	if err != nil {
		t.Fatalf("schema version: %v", err)
	}
	if number != 1 || dirty {
		t.Fatalf("schema version = (%d, %v), want (1, false)", number, dirty)
	}
}

func TestOpenStorageRejectsDirtyMigration(t *testing.T) {
	t.Parallel()

	dbPath := filepath.Join(t.TempDir(), FileName)
	dbConn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	mustExec(
		t,
		dbConn,
		`CREATE TABLE schema_version(number INTEGER NOT NULL, dirty BOOLEAN NOT NULL);`,
	)
	mustExec(t, dbConn, `INSERT INTO schema_version(number, dirty) VALUES(1, TRUE);`)
	if err := dbConn.Close(); err != nil {
		t.Fatalf("close sqlite: %v", err)
	}

	storage, err := OpenStorage(dbPath)
	if err == nil {
		_ = storage.Close()
		t.Fatal("expected dirty migration error")
	}
	if got := err.Error(); !strings.Contains(got, "dirty at version 1") {
		t.Fatalf("error = %q, want dirty version", got)
	}
}

func TestOpenStorageRejectsNewerSchemaVersion(t *testing.T) {
	t.Parallel()

	dbPath := filepath.Join(t.TempDir(), FileName)
	dbConn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	mustExec(
		t,
		dbConn,
		`CREATE TABLE schema_version(number INTEGER NOT NULL, dirty BOOLEAN NOT NULL);`,
	)
	mustExec(t, dbConn, `INSERT INTO schema_version(number, dirty) VALUES(2, FALSE);`)
	if err := dbConn.Close(); err != nil {
		t.Fatalf("close sqlite: %v", err)
	}

	storage, err := OpenStorage(dbPath)
	if err == nil {
		_ = storage.Close()
		t.Fatal("expected newer schema version error")
	}
	if got := err.Error(); !strings.Contains(got, "newer than supported version 1") {
		t.Fatalf("error = %q, want newer schema version", got)
	}
}

func TestListSyncBlobIndexRecordsUsesStoredExpiryWithoutParsingBlob(t *testing.T) {
	t.Parallel()

	dbPath := filepath.Join(t.TempDir(), FileName)
	storage, err := OpenStorage(dbPath)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	expiresAt := uint32(time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC).Unix())
	var blobID [proto.SyncBlobIDSize]byte
	binary.BigEndian.PutUint32(blobID[:4], 0x12345678)
	copy(blobID[4:], []byte("index-record-keeps-expiry-column"))

	mustExec(
		t,
		storage.db,
		`INSERT INTO sync_blobs(blob_id, blob, source, expires_at) VALUES (?, ?, ?, ?);`,
		blobID[:],
		[]byte("not-a-pow-envelope"),
		"local",
		expiresAt,
	)

	records, err := storage.ListSyncBlobIndexRecords(context.Background())
	if err != nil {
		t.Fatalf("list sync blob index records: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected 1 sync blob index record, got %d", len(records))
	}
	if records[0].BlobID != proto.SyncBlobID(blobID) {
		t.Fatalf("unexpected blob id: got %x want %x", records[0].BlobID, blobID)
	}
	if records[0].ExpiresAt != expiresAt {
		t.Fatalf("expected expires_at %d, got %d", expiresAt, records[0].ExpiresAt)
	}
}

func TestDeleteExpiredSyncBlobsRemovesOnlyExpiredRows(t *testing.T) {
	t.Parallel()

	dbPath := filepath.Join(t.TempDir(), FileName)
	storage, err := OpenStorage(dbPath)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	now := uint32(time.Date(2026, time.March, 4, 5, 6, 7, 500_000_000, time.UTC).Unix())
	expiredAt := uint32(time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC).Unix())
	freshAt := uint32(time.Date(2026, time.March, 4, 5, 6, 8, 0, time.UTC).Unix())

	var expiredID [proto.SyncBlobIDSize]byte
	binary.BigEndian.PutUint32(expiredID[:4], 0x11111111)
	copy(expiredID[4:], []byte("expired-sync-blob-row-to-delete"))
	var freshID [proto.SyncBlobIDSize]byte
	binary.BigEndian.PutUint32(freshID[:4], 0x22222222)
	copy(freshID[4:], []byte("fresh-sync-blob-row-to-keep----"))

	mustExec(
		t,
		storage.db,
		`INSERT INTO sync_blobs(blob_id, blob, source, expires_at) VALUES (?, ?, ?, ?), (?, ?, ?, ?);`,
		expiredID[:],
		[]byte("expired"),
		"local",
		expiredAt,
		freshID[:],
		[]byte("fresh"),
		"local",
		freshAt,
	)

	deleted, err := storage.DeleteExpiredSyncBlobs(context.Background(), now)
	if err != nil {
		t.Fatalf("delete expired sync blobs: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1", deleted)
	}

	expiredBlob, err := storage.GetSyncBlobByID(context.Background(), proto.SyncBlobID(expiredID))
	if err != nil {
		t.Fatalf("get expired sync blob: %v", err)
	}
	if expiredBlob != nil {
		t.Fatal("expected expired sync blob to be deleted")
	}

	freshBlob, err := storage.GetSyncBlobByID(context.Background(), proto.SyncBlobID(freshID))
	if err != nil {
		t.Fatalf("get fresh sync blob: %v", err)
	}
	if freshBlob == nil {
		t.Fatal("expected fresh sync blob to remain")
	}
}

func TestDeleteSyncBlobByIDRemovesOnlyRequestedRow(t *testing.T) {
	t.Parallel()

	dbPath := filepath.Join(t.TempDir(), FileName)
	storage, err := OpenStorage(dbPath)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	var firstID [proto.SyncBlobIDSize]byte
	binary.BigEndian.PutUint32(firstID[:4], 0x33333333)
	copy(firstID[4:], []byte("delete-this-sync-blob-row----"))
	var secondID [proto.SyncBlobIDSize]byte
	binary.BigEndian.PutUint32(secondID[:4], 0x44444444)
	copy(secondID[4:], []byte("keep-this-sync-blob-row------"))

	expiresAt := uint32(time.Date(2026, time.March, 4, 5, 6, 8, 0, time.UTC).Unix())
	mustExec(
		t,
		storage.db,
		`INSERT INTO sync_blobs(blob_id, blob, source, expires_at) VALUES (?, ?, ?, ?), (?, ?, ?, ?);`,
		firstID[:],
		[]byte("first"),
		"local",
		expiresAt,
		secondID[:],
		[]byte("second"),
		"local",
		expiresAt,
	)

	if err := storage.DeleteSyncBlobByID(context.Background(), proto.SyncBlobID(firstID)); err != nil {
		t.Fatalf("delete sync blob by id: %v", err)
	}

	firstBlob, err := storage.GetSyncBlobByID(context.Background(), proto.SyncBlobID(firstID))
	if err != nil {
		t.Fatalf("get first sync blob: %v", err)
	}
	if firstBlob != nil {
		t.Fatal("expected deleted sync blob to be gone")
	}

	secondBlob, err := storage.GetSyncBlobByID(context.Background(), proto.SyncBlobID(secondID))
	if err != nil {
		t.Fatalf("get second sync blob: %v", err)
	}
	if secondBlob == nil {
		t.Fatal("expected non-deleted sync blob to remain")
	}
}

func TestMailboxMessagesSortByUpdatedAtAndScanDeliveryMetadata(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), FileName)
	storage, err := OpenStorage(dbPath)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer func() { _ = storage.Close() }()

	sender := mustTestAddress(t, 0x10, 0).String()
	recipient := mustTestAddress(t, 0x20, 0).String()
	firstCreatedAt := time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC)
	secondCreatedAt := firstCreatedAt.Add(time.Second)
	firstUpdatedAt := firstCreatedAt.Add(10 * time.Second)
	secondUpdatedAt := firstCreatedAt.Add(5 * time.Second)
	firstID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	secondID := uuid.MustParse("00000000-0000-0000-0000-000000000002")

	if err := storage.InsertMessage(ctx, model.Message{
		ID:               firstID,
		SenderAddress:    sender,
		RecipientAddress: recipient,
		CreatedAt:        firstCreatedAt,
		UpdatedAt:        firstUpdatedAt,
		ExpiresAt:        firstCreatedAt.Add(time.Hour),
		TTLSeconds:       3600,
		PayloadType:      proto.MessageTypePlain,
		Payload:          []byte("first"),
		State:            model.MessageStateReceived,
		ReliableDelivery: true,
	}); err != nil {
		t.Fatalf("insert first message: %v", err)
	}
	if err := storage.InsertMessage(ctx, model.Message{
		ID:               secondID,
		SenderAddress:    sender,
		RecipientAddress: recipient,
		CreatedAt:        secondCreatedAt,
		UpdatedAt:        secondUpdatedAt,
		ExpiresAt:        secondCreatedAt.Add(time.Hour),
		TTLSeconds:       3600,
		PayloadType:      proto.MessageTypePlain,
		Payload:          []byte("second"),
		State:            model.MessageStateReceived,
	}); err != nil {
		t.Fatalf("insert second message: %v", err)
	}

	messages, err := storage.ListMessagesByRecipientAddress(ctx, recipient)
	if err != nil {
		t.Fatalf("list messages by recipient: %v", err)
	}
	if len(messages) != 2 {
		t.Fatalf("message count = %d, want 2", len(messages))
	}
	if messages[0].ID != firstID {
		t.Fatalf("first sorted message = %s, want %s", messages[0].ID, firstID)
	}
	if !messages[0].UpdatedAt.Equal(firstUpdatedAt) {
		t.Fatalf("updated_at = %s, want %s", messages[0].UpdatedAt, firstUpdatedAt)
	}
	if !messages[0].ReliableDelivery {
		t.Fatal("expected reliable delivery to scan as true")
	}
}

func mustExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func mustTestAddress(t *testing.T, seed byte, policy uint8) proto.Address {
	t.Helper()
	publicKey := make([]byte, 32)
	for i := range publicKey {
		publicKey[i] = seed + byte(i)
	}
	address, err := proto.NewAddressV1(publicKey, policy)
	if err != nil {
		t.Fatalf("new address: %v", err)
	}
	return address
}
