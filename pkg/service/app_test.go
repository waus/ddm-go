package service

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	configpkg "github.com/waus/ddm-go/pkg/config"
	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/google/uuid"
)

const testAdminPrivateKeyHex = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0fd9bf2148748a85c89da5aad8ee0b0fc2d105fd39d41a4c796536354f0ae2900c"
const testPowScaleMultiplier uint64 = 32
const testPowBaseTarget uint64 = 1000
const testPowScaleDivisorDefault uint64 = 7_373
const testPowModulusHex = "dff91e2d2fe04b05c94cd448db087c86c1e8a3aa27147cc6a6a29bfb3dad8d85b24e4a4cc2a1a06531603f15f5a41d52b63a53a6d60d647faeb169a12e78d900f22c14bb32e18ab9d99d37403c1860d5b84c6fc0b53b462b9ef193762a84efe6872f72348e210e0584d521a26ee9f983473e2feefe1ff5470abf0f13ea3e8bbd"

func TestCreateAccountCreatesAddress(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	account, err := service.CreateAccount(context.Background(), "alice")
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	if account.Address == "" {
		t.Fatalf("expected non-empty address")
	}
	if account.StreamID == 0 {
		t.Fatalf("expected non-zero stream id")
	}

	accounts, err := service.ListAccounts(context.Background())
	if err != nil {
		t.Fatalf("list accounts: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}
}

func TestCreateAccountWithPolicyStoresAddressPolicy(t *testing.T) {
	t.Parallel()

	service := newTestService(t)
	defer func() { _ = service.Close() }()

	account, err := service.CreateAccountWithPolicy(context.Background(), "alice", proto.AddressPolicyAckExpected)
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	address, err := proto.ParseAddress(account.Address)
	if err != nil {
		t.Fatalf("parse address: %v", err)
	}
	if !address.RequiresACK() {
		t.Fatalf("expected ack policy to be set")
	}
}

func TestCreateAccountCanBeCalledTwiceWithDifferentNames(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	service := newTestService(t)
	defer func() { _ = service.Close() }()

	first, err := service.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("first account: %v", err)
	}
	second, err := service.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("second account: %v", err)
	}
	if first.Address == second.Address {
		t.Fatalf("expected distinct addresses for separate accounts")
	}

	accounts, err := service.ListAccounts(ctx)
	if err != nil {
		t.Fatalf("list accounts: %v", err)
	}
	if len(accounts) != 2 {
		t.Fatalf("expected 2 accounts, got %d", len(accounts))
	}
}

func TestStatusReportsSyncRuntime(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	defer func() { _ = service.Close() }()

	if err := service.syncWorker.addServer(ctx, &testRestoreServer{prefix: "status://"}); err != nil {
		t.Fatalf("add server: %v", err)
	}
	now := time.Now().UTC()
	for id, lastOnlineAt := range map[string]time.Time{
		"status://recent": now.Add(-30 * time.Second),
		"status://old":    now.Add(-2 * time.Hour),
	} {
		added, err := service.syncWorker.sources.Add(&testPoolSource{id: id, flags: model.SyncSourceFlagSupportTree})
		if err != nil {
			t.Fatalf("add source %s: %v", id, err)
		}
		if !added {
			t.Fatalf("source %s was not added", id)
		}
		service.syncWorker.sources.mutex.Lock()
		wrapped := service.syncWorker.sources.sources[id]
		service.syncWorker.sources.mutex.Unlock()
		wrapped.markOnline(lastOnlineAt)
	}

	expiresAt := uint32(time.Now().Add(time.Hour).Unix())
	for _, streamID := range []proto.StreamID{1, 2} {
		if err := service.syncWorker.addBlob(makeTestSyncBlob(t, streamID, expiresAt)); err != nil {
			t.Fatalf("add blob: %v", err)
		}
	}

	status := service.Status()
	if len(status.ActiveServers) != 2 || status.ActiveServers[0] != "file" || status.ActiveServers[1] != "test" {
		t.Fatalf("active servers = %v, want [file test]", status.ActiveServers)
	}
	if status.ActivePeers != 1 {
		t.Fatalf("active peers = %d, want 1", status.ActivePeers)
	}
	if status.AllKnownPeers != 2 {
		t.Fatalf("all known peers = %d, want 2", status.AllKnownPeers)
	}
	if status.TotalSyncedMessages != 2 {
		t.Fatalf("total synced messages = %d, want 2", status.TotalSyncedMessages)
	}
}

func TestCreateAccountRejectsDuplicateName(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	service := newTestService(t)
	defer func() { _ = service.Close() }()

	if _, err := service.CreateAccount(ctx, "alice"); err != nil {
		t.Fatalf("first account: %v", err)
	}
	if _, err := service.CreateAccount(ctx, "alice"); err == nil {
		t.Fatalf("expected duplicate name error")
	}
	if _, err := service.CreateAccount(ctx, "ALICE"); err == nil {
		t.Fatalf("expected duplicate name error for case-insensitive match")
	}

	accounts, err := service.ListAccounts(ctx)
	if err != nil {
		t.Fatalf("list accounts: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account after duplicate attempts, got %d", len(accounts))
	}
}

func TestSendProducesBlobAcceptedByParser(t *testing.T) {
	skipPowTestInShortMode(t)
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()

	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	msg, err := alice.SendTextMessage(ctx, *aliceAccount, recipient, "hello bob", 12*time.Hour)
	if err != nil {
		t.Fatalf("send plain: %v", err)
	}
	if msg.TTLSeconds != int64((12 * time.Hour).Seconds()) {
		t.Fatalf("stored ttl seconds = %d, want user ttl %d", msg.TTLSeconds, int64((12 * time.Hour).Seconds()))
	}
	if msg.State != model.MessageStateCreated {
		t.Fatalf("expected state %q, got %q", model.MessageStateCreated, msg.State)
	}
	if !msg.IsRead {
		t.Fatalf("expected outbound message to be read immediately")
	}
	if err := waitForMessageState(ctx, alice, msg.ID, model.MessageStatePowSynced, 10*time.Second); err != nil {
		t.Fatalf("wait for outbound pow sync: %v", err)
	}

	blobs, err := alice.storage.ListSyncBlobsByStreamPrefix(ctx, msg.StreamID.Hex())
	if err != nil {
		t.Fatalf("list sync blobs: %v", err)
	}
	if len(blobs) != 1 {
		t.Fatalf("expected 1 sync blob, got %d", len(blobs))
	}

	blobID, encrypted, err := alice.validateSyncBlob(blobs[0].Blob)
	if err != nil {
		t.Fatalf("parse and validate blob: %v", err)
	}
	if blobID != blobs[0].BlobID {
		t.Fatalf("blob id = %s, want %s", blobID.Hex(), blobs[0].BlobID.Hex())
	}
	if encrypted.StreamNumber != msg.StreamID {
		t.Fatalf("stream id = %s, want %s", encrypted.StreamNumber.Hex(), msg.StreamID.Hex())
	}

	plaintext, err := encryption.DecryptWithPrivateKey(bobAccount.PrivateKey, encrypted.Payload)
	if err != nil {
		t.Fatalf("decrypt sent message: %v", err)
	}
	decrypted, err := (proto.UnencryptedMessageData{}).FromBytes(plaintext)
	if err != nil {
		t.Fatalf("decode sent message: %v", err)
	}
	if len(decrypted.AckData) != 0 {
		t.Fatalf("expected no ack data for recipient without ack policy, got %d bytes", len(decrypted.AckData))
	}
}

func TestSendStoresDiscoveredContact(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	if _, err := alice.SendTextMessage(ctx, *aliceAccount, recipient, "hello bob", time.Hour); err != nil {
		t.Fatalf("send plain: %v", err)
	}

	contacts, err := alice.ListContacts(ctx, *aliceAccount)
	if err != nil {
		t.Fatalf("list contacts: %v", err)
	}
	if len(contacts) != 1 {
		t.Fatalf("expected 1 contact, got %d", len(contacts))
	}
	contact := contacts[0]
	if contact.Address != bobAccount.Address {
		t.Fatalf("contact address = %q, want %q", contact.Address, bobAccount.Address)
	}
	if contact.Account != aliceAccount.Address {
		t.Fatalf("contact account = %q, want %q", contact.Account, aliceAccount.Address)
	}
	if contact.Approved {
		t.Fatalf("discovered contact must not be approved")
	}
}

func TestPublishEphemeralRandomMessageStoresOnlySyncBlob(t *testing.T) {
	skipPowTestInShortMode(t)
	t.Parallel()

	ctx := context.Background()
	service := newTestService(t)
	defer func() { _ = service.Close() }()

	blob, err := service.publishEphemeralRandomMessage(ctx, time.Hour, 8, 16)
	if err != nil {
		t.Fatalf("publish noise: %v", err)
	}
	if blob.Source != model.SyncBlobSourceLocal {
		t.Fatalf("blob source = %q, want %q", blob.Source, model.SyncBlobSourceLocal)
	}

	stored, err := service.storage.GetSyncBlobByID(ctx, blob.BlobID)
	if err != nil {
		t.Fatalf("get stored blob: %v", err)
	}
	if stored == nil {
		t.Fatal("expected stored sync blob")
	}

	parsedID, encrypted, err := service.validateSyncBlob(stored.Blob)
	if err != nil {
		t.Fatalf("parse and validate noise blob: %v", err)
	}
	if parsedID != blob.BlobID {
		t.Fatalf("parsed blob id = %s, want %s", parsedID.Hex(), blob.BlobID.Hex())
	}
	if encrypted.StreamNumber == 0 {
		t.Fatal("expected non-zero noise stream id")
	}

	messages, err := service.storage.ListMessages(ctx)
	if err != nil {
		t.Fatalf("list messages: %v", err)
	}
	if len(messages) != 0 {
		t.Fatalf("expected no local message records for noise, got %d", len(messages))
	}
}

func TestReliableDeliveryRetryRefreshesExpiredPowSyncedMessage(t *testing.T) {
	skipPowTestInShortMode(t)
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()
	bobAccount, err := bob.CreateAccountWithPolicy(ctx, "bob", proto.AddressPolicyAckExpected)
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	msg, err := alice.SendTextMessage(ctx, *aliceAccount, recipient, "hello bob", time.Hour)
	if err != nil {
		t.Fatalf("send plain: %v", err)
	}
	if !msg.ReliableDelivery {
		t.Fatalf("expected reliable delivery message")
	}
	if err := waitForMessageState(ctx, alice, msg.ID, model.MessageStatePowSynced, 10*time.Second); err != nil {
		t.Fatalf("wait for outbound pow sync: %v", err)
	}

	expiredAt := time.Now().UTC().Add(-time.Minute)
	if err := alice.storage.UpdateMessageExpiry(ctx, msg.ID, expiredAt, expiredAt); err != nil {
		t.Fatalf("expire message: %v", err)
	}
	before, err := alice.storage.ListSyncBlobsByStreamPrefix(ctx, msg.StreamID.Hex())
	if err != nil {
		t.Fatalf("list sync blobs before retry: %v", err)
	}

	retryNow := time.Now().UTC()
	alice.retryExpiredReliableDelivery(ctx, retryNow, slog.New(slog.NewTextHandler(io.Discard, nil)))

	after, err := alice.storage.ListSyncBlobsByStreamPrefix(ctx, msg.StreamID.Hex())
	if err != nil {
		t.Fatalf("list sync blobs after retry: %v", err)
	}
	if len(after) <= len(before) {
		t.Fatalf("sync blobs after retry = %d, want more than %d", len(after), len(before))
	}
	stored, err := alice.storage.GetMessageByID(ctx, msg.ID)
	if err != nil {
		t.Fatalf("get retried message: %v", err)
	}
	if stored == nil {
		t.Fatalf("retried message not found")
	}
	if !stored.CreatedAt.Equal(msg.CreatedAt) {
		t.Fatalf("created_at changed: got %s want %s", stored.CreatedAt, msg.CreatedAt)
	}
	if stored.State != model.MessageStatePowSynced {
		t.Fatalf("state = %q, want %q", stored.State, model.MessageStatePowSynced)
	}
	if !stored.ExpiresAt.After(retryNow) {
		t.Fatalf("expires_at = %s, want after retry time %s", stored.ExpiresAt, retryNow)
	}
}

func TestAccountOverviewAndMailboxQueries(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	aliceService := newTestService(t)
	defer func() { _ = aliceService.Close() }()
	bobService := newTestService(t)
	defer func() { _ = bobService.Close() }()

	alice, err := aliceService.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bob, err := aliceService.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}
	bobRemote, err := bobService.CreateAccount(ctx, "bob-remote")
	if err != nil {
		t.Fatalf("bob remote init: %v", err)
	}

	bobRecipient := mustParseRecipient(t, bob.Address)
	if _, err := aliceService.SendTextMessage(ctx, *alice, bobRecipient, "hello local bob", 2*time.Hour); err != nil {
		t.Fatalf("send local message: %v", err)
	}

	aliceRecipient := mustParseRecipient(t, alice.Address)
	inbound, err := bobService.SendTextMessage(ctx, *bobRemote, aliceRecipient, "hello alice", 2*time.Hour)
	if err != nil {
		t.Fatalf("send inbound message: %v", err)
	}
	if err := aliceService.storage.InsertMessage(ctx, model.Message{
		ID:               inbound.ID,
		SenderAddress:    inbound.SenderAddress,
		RecipientAddress: inbound.RecipientAddress,
		CreatedAt:        inbound.CreatedAt,
		ExpiresAt:        inbound.ExpiresAt,
		IsRead:           false,
		TTLSeconds:       inbound.TTLSeconds,
		PayloadType:      inbound.PayloadType,
		Payload:          append([]byte(nil), inbound.Payload...),
		State:            model.MessageStateReceived,
	}); err != nil {
		t.Fatalf("insert inbound message: %v", err)
	}

	aliceOverview, err := aliceService.GetAccountOverview(ctx, *alice)
	if err != nil {
		t.Fatalf("alice overview: %v", err)
	}
	if aliceOverview.InboxCount != 1 {
		t.Fatalf("expected 1 inbox message, got %d", aliceOverview.InboxCount)
	}
	if aliceOverview.OutboxCount != 1 {
		t.Fatalf("expected 1 outbox message, got %d", aliceOverview.OutboxCount)
	}

	aliceInbox, err := aliceService.ListMailboxMessages(ctx, *alice, MailboxInbox)
	if err != nil {
		t.Fatalf("alice inbox: %v", err)
	}
	if len(aliceInbox) != 1 {
		t.Fatalf("expected 1 inbox entry, got %d", len(aliceInbox))
	}
	if string(aliceInbox[0].Payload) != "hello alice" {
		t.Fatalf("unexpected inbox payload: %q", string(aliceInbox[0].Payload))
	}
	if aliceInbox[0].IsRead {
		t.Fatalf("expected inbox message to remain unread")
	}

	aliceOutbox, err := aliceService.ListMailboxMessages(ctx, *alice, MailboxOutbox)
	if err != nil {
		t.Fatalf("alice outbox: %v", err)
	}
	if len(aliceOutbox) != 1 {
		t.Fatalf("expected 1 outbox entry, got %d", len(aliceOutbox))
	}
	if string(aliceOutbox[0].Payload) != "hello local bob" {
		t.Fatalf("unexpected outbox payload: %q", string(aliceOutbox[0].Payload))
	}
	if !aliceOutbox[0].IsRead {
		t.Fatalf("expected outbox message to be read")
	}
}

func TestSendMessageDoesNotStartOutboxWorkerOutsideDaemon(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()

	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	msg, err := alice.SendTextMessage(ctx, *aliceAccount, recipient, "hello bob", 2*time.Hour)
	if err != nil {
		t.Fatalf("send text: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	stored, err := alice.storage.GetMessageByID(ctx, msg.ID)
	if err != nil {
		t.Fatalf("get message by id: %v", err)
	}
	if stored == nil {
		t.Fatalf("expected stored message")
	}
	if stored.State != model.MessageStateCreated {
		t.Fatalf("expected state %q without daemon, got %q", model.MessageStateCreated, stored.State)
	}
	if !stored.IsRead {
		t.Fatalf("expected stored outbound message to be read")
	}
}

func TestMarkMessageReadMarksInboxMessage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	aliceService := newTestService(t)
	defer func() { _ = aliceService.Close() }()
	bobService := newTestService(t)
	defer func() { _ = bobService.Close() }()

	alice, err := aliceService.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bob, err := bobService.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	inbound := mustBuildImportedEncryptedMessageForTest(t, *alice, *bob, func(*unencryptedEnvelopeForTest) {})
	if err := aliceService.processImportedEncryptedMessage(ctx, inbound); err != nil {
		t.Fatalf("import inbound message: %v", err)
	}

	inbox, err := aliceService.ListMailboxMessages(ctx, *alice, MailboxInbox)
	if err != nil {
		t.Fatalf("list inbox: %v", err)
	}
	if len(inbox) != 1 {
		t.Fatalf("expected one inbox message, got %d", len(inbox))
	}
	if inbox[0].IsRead {
		t.Fatal("expected imported message to start unread")
	}

	if err := aliceService.MarkMessageRead(ctx, *alice, inbox[0].ID); err != nil {
		t.Fatalf("mark message read: %v", err)
	}

	stored, err := aliceService.storage.GetMessageByID(ctx, inbox[0].ID)
	if err != nil {
		t.Fatalf("get message by id: %v", err)
	}
	if stored == nil {
		t.Fatal("expected stored message")
	}
	if !stored.IsRead {
		t.Fatal("expected inbox message to be marked read")
	}
}

func TestSendTextMessageRequiresSenderAddress(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()

	if _, err := alice.CreateAccount(ctx, "alice"); err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	if _, err := alice.SendTextMessage(ctx, model.Account{}, recipient, "hello bob", 12*time.Hour); err == nil {
		t.Fatalf("expected empty sender error")
	}
}

func TestSendTextMessageRejectsUnknownSenderAddress(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()

	if _, err := alice.CreateAccount(ctx, "alice"); err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	unknownSender := model.Account{Address: "age1unknownsender"}
	if _, err := alice.SendTextMessage(ctx, unknownSender, recipient, "hello bob", 12*time.Hour); err == nil {
		t.Fatalf("expected unknown sender error")
	}
}

func TestSendMarkdownMessage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()

	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	msg, err := alice.SendMarkdownMessage(ctx, *aliceAccount, recipient, "# hello bob", 2*time.Hour)
	if err != nil {
		t.Fatalf("send markdown: %v", err)
	}
	if msg.PayloadType != proto.MessageTypeMarkdown {
		t.Fatalf("expected payload type %d, got %d", proto.MessageTypeMarkdown, msg.PayloadType)
	}
}

func TestSendTextMessageRejectsPayloadAboveLimit(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	bob := newTestService(t)
	defer func() { _ = bob.Close() }()

	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	recipient := mustParseRecipient(t, bobAccount.Address)
	tooLarge := strings.Repeat("a", proto.MaxMessagePayloadBytes+1)
	if _, err := alice.SendTextMessage(ctx, *aliceAccount, recipient, tooLarge, 2*time.Hour); err == nil {
		t.Fatalf("expected payload size error")
	}
}

func newTestService(t *testing.T) *App {
	t.Helper()
	return newTestServiceWithWorkdir(t, t.TempDir())
}

func newTestServiceWithWorkdir(t *testing.T, workdir string) *App {
	t.Helper()
	svc, err := NewApp(workdir)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	blob := mustBuildSignedTestConfigRecordBlob(t, 999, testPowScaleDivisor(t))
	record := proto.ConfigRecord(blob)
	if _, err := configpkg.ParseRecord(record); err != nil {
		t.Fatalf("validate test config record: %v", err)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("close service before restart: %v", err)
	}
	insertTestConfigRecord(t, workdir, record)
	svc, err = NewApp(workdir)
	if err != nil {
		t.Fatalf("new service after config upsert: %v", err)
	}
	return svc
}

func insertTestConfigRecord(t *testing.T, workdir string, record proto.ConfigRecord) {
	t.Helper()

	config, err := configpkg.ParseRecord(record)
	if err != nil {
		t.Fatalf("parse test config record: %v", err)
	}
	dbConn, err := sql.Open("sqlite", filepath.Join(workdir, db.FileName))
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	defer func() { _ = dbConn.Close() }()

	_, err = dbConn.Exec(
		`INSERT INTO config(seqno, payload, created_at)
		VALUES(?, ?, ?)
		ON CONFLICT(seqno) DO UPDATE SET
			payload = excluded.payload;`,
		int64(config.SeqNo),
		record.Bytes(),
		time.Now().UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		t.Fatalf("insert test config record: %v", err)
	}
}

func createTestAccountWithPolicy(
	ctx context.Context,
	service *App,
	t *testing.T,
	name string,
	policy uint8,
) (*model.Account, error) {
	t.Helper()

	publicKey, privateKey, err := encryption.NewAccountKeys()
	if err != nil {
		return nil, err
	}
	address, err := proto.NewAddressV1(publicKey, policy)
	if err != nil {
		return nil, err
	}
	return service.storage.CreateAccount(ctx, model.Account{
		Name:       name,
		Address:    address.String(),
		PublicKey:  publicKey,
		PrivateKey: privateKey,
		StreamID:   address.StreamID(),
		CreatedAt:  time.Now().UTC(),
	})
}

func mustBuildSignedTestConfigRecordBlob(t *testing.T, seqNo uint64, scaleDivisor uint64) []byte {
	t.Helper()

	privateKey, err := hex.DecodeString(testAdminPrivateKeyHex)
	if err != nil {
		t.Fatalf("decode test admin private key: %v", err)
	}
	defaultCore := mustDefaultConfigCore(t)
	record, err := buildSignedV1RecordForTest(proto.ConfigV1Core{
		SeqNo:           seqNo,
		ActiveFrom:      time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC),
		PowBaseTarget:   defaultCore.PowBaseTarget,
		PowScaleDivisor: scaleDivisor,
		PowModulus:      defaultCore.PowModulus,
	}, privateKey)
	if err != nil {
		t.Fatalf("build signed test config: %v", err)
	}
	return record.Bytes()
}

func mustDefaultConfigCore(t *testing.T) proto.ConfigV1Core {
	t.Helper()
	powModulus, err := parseTestPowModulusHex(testPowModulusHex)
	if err != nil {
		t.Fatalf("parse test pow modulus: %v", err)
	}
	return proto.ConfigV1Core{
		PowBaseTarget:   testPowBaseTarget,
		PowScaleDivisor: testPowScaleDivisorDefault,
		PowModulus:      powModulus,
	}
}

func testPowScaleDivisor(t *testing.T) uint64 {
	t.Helper()
	return mustDefaultConfigCore(t).PowScaleDivisor * testPowScaleMultiplier
}

func buildSignedV1RecordForTest(core proto.ConfigV1Core, privateKey []byte) (proto.ConfigRecord, error) {
	payload, err := proto.BuildConfigV1Payload(core, privateKey)
	if err != nil {
		return proto.ConfigRecord{}, err
	}
	payloadBytes, err := payload.MarshalBinary()
	if err != nil {
		return proto.ConfigRecord{}, err
	}
	return proto.BuildConfigRecord(configpkg.RecordVersionV1, payloadBytes)
}

func parseTestPowModulusHex(value string) ([proto.PowModulusSize]byte, error) {
	var out [proto.PowModulusSize]byte
	raw, err := hex.DecodeString(value)
	if err != nil {
		return out, err
	}
	if len(raw) != proto.PowModulusSize {
		return out, fmt.Errorf("pow modulus must be %d bytes, got %d", proto.PowModulusSize, len(raw))
	}
	copy(out[:], raw)
	return out, nil
}

func skipPowTestInShortMode(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skip PoW integration test in short mode")
	}
}

func mustParseRecipient(t *testing.T, address string) proto.Address {
	t.Helper()
	recipient, err := proto.ParseAddress(address)
	if err != nil {
		t.Fatalf("parse recipient: %v", err)
	}
	return recipient
}

func waitForMessageState(
	ctx context.Context,
	service *App,
	messageID uuid.UUID,
	state string,
	timeout time.Duration,
) error {
	if timeout < 30*time.Second {
		timeout = 30 * time.Second
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		messages, err := service.storage.ListMessages(ctx)
		if err != nil {
			return err
		}
		for _, message := range messages {
			if message.ID == messageID {
				if message.State == state {
					return nil
				}
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fmt.Errorf("message %s did not reach state %s within %s", messageID.String(), state, timeout)
}

func TestSyncSourceWorkerPreloadsExistingBlobsAndServesSourceLookups(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	workdir := t.TempDir()
	service := newTestServiceWithWorkdir(t, workdir)

	blob := makeTestSyncBlob(t, 0x01020304, uint32(time.Now().Add(time.Hour).Unix()))
	inserted, err := service.storage.InsertSyncBlob(ctx, blob)
	if err != nil {
		t.Fatalf("insert sync blob: %v", err)
	}
	if !inserted {
		t.Fatal("expected sync blob insert")
	}
	expiredBlob := makeTestSyncBlob(t, 0x01020304, uint32(time.Now().Add(-time.Hour).Unix()))
	inserted, err = service.storage.InsertSyncBlob(ctx, expiredBlob)
	if err != nil {
		t.Fatalf("insert expired sync blob: %v", err)
	}
	if !inserted {
		t.Fatal("expected expired sync blob insert")
	}

	if err := service.Close(); err != nil {
		t.Fatalf("close service before preload: %v", err)
	}
	service, err = NewApp(workdir)
	if err != nil {
		t.Fatalf("new service after preload fixtures: %v", err)
	}
	defer func() { _ = service.Close() }()

	storedExpiredBlob, err := service.storage.GetSyncBlobByID(ctx, expiredBlob.BlobID)
	if err != nil {
		t.Fatalf("get expired sync blob after startup: %v", err)
	}
	if storedExpiredBlob != nil {
		t.Fatal("expected startup preload to delete expired sync blob from storage")
	}

	source := service.syncWorker

	configs, err := source.GetConfigs(ctx)
	if err != nil {
		t.Fatalf("get configs: %v", err)
	}
	if len(configs) == 0 {
		t.Fatal("expected at least one config")
	}

	root, err := source.GetMessageIndexRoot(ctx)
	if err != nil {
		t.Fatalf("get message index root: %v", err)
	}
	if root == nil {
		t.Fatal("expected message index root")
	}
	rootID := root.Hash()

	node, err := source.GetMessageIndexNode(ctx, rootID)
	if err != nil {
		t.Fatalf("get message index node: %v", err)
	}
	if node == nil {
		t.Fatal("expected message index node by root hash")
	}
	nodeID := node.Hash()
	if nodeID != rootID {
		t.Fatalf("node hash = %x, want %x", nodeID, rootID)
	}

	missing := proto.SyncBlobID{0xff}
	results, err := source.GetSyncBlobs(ctx, []proto.SyncBlobID{blob.BlobID, missing, expiredBlob.BlobID, blob.BlobID})
	if err != nil {
		t.Fatalf("get sync blobs: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("results len = %d, want 4", len(results))
	}
	if results[0] == nil || string(results[0].Payload) != string(blob.Blob) {
		t.Fatal("expected first blob payload")
	}
	if results[1] != nil {
		t.Fatal("expected missing blob result")
	}
	if results[2] != nil {
		t.Fatal("expected expired blob result to be filtered out")
	}
	if results[3] == nil || results[3].ID != blob.BlobID {
		t.Fatal("expected duplicate lookup to be preserved")
	}
}

func TestSyncSourceWorkerSubmitUpdatesMessageIndexRoot(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	service := newTestService(t)
	defer func() { _ = service.Close() }()

	initialRoot, err := service.syncWorker.GetMessageIndexRoot(ctx)
	if err != nil {
		t.Fatalf("get initial root: %v", err)
	}
	if initialRoot == nil {
		t.Fatal("expected empty root before submissions")
	}
	if initialRoot.Branch == nil {
		t.Fatal("expected initial branch root")
	}
	if got := initialRoot.Branch.ChildrenCount; got != 0 {
		t.Fatalf("initial root children count = %d, want 0", got)
	}

	initialRootID := initialRoot.Hash()
	initialNode, err := service.syncWorker.GetMessageIndexNode(ctx, initialRootID)
	if err != nil {
		t.Fatalf("get initial root node: %v", err)
	}
	if initialNode == nil {
		t.Fatal("expected initial root node lookup")
	}

	blob := makeTestSyncBlob(t, 0x05060708, uint32(time.Now().Add(time.Hour).Unix()))
	inserted, err := service.storage.InsertSyncBlob(ctx, blob)
	if err != nil {
		t.Fatalf("insert sync blob: %v", err)
	}
	if !inserted {
		t.Fatal("expected sync blob insert")
	}
	if err := service.syncWorker.addBlob(blob); err != nil {
		t.Fatalf("submit sync blob to worker: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		root, err := service.syncWorker.GetMessageIndexRoot(ctx)
		if err != nil {
			t.Fatalf("get root after submit: %v", err)
		}
		rootID := root.Hash()
		if rootID == initialRootID {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		node, err := service.syncWorker.GetMessageIndexNode(ctx, rootID)
		if err != nil {
			t.Fatalf("get node after submit: %v", err)
		}
		if node != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("timed out waiting for submitted blob to reach sync source pool")
}

func TestSendMessageFeedsRunningSyncSourceWorker(t *testing.T) {
	skipPowTestInShortMode(t)
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()
	initialRoot, err := alice.syncWorker.GetMessageIndexRoot(ctx)
	if err != nil {
		t.Fatalf("get initial root: %v", err)
	}
	initialRootID := initialRoot.Hash()

	bob := newTestService(t)
	defer func() { _ = bob.Close() }()

	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bobAccount, err := bob.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	message, err := alice.SendTextMessage(ctx, *aliceAccount, mustParseRecipient(t, bobAccount.Address), "hello sync source", 2*time.Hour)
	if err != nil {
		t.Fatalf("send plain: %v", err)
	}
	if err := waitForMessageState(ctx, alice, message.ID, model.MessageStatePowSynced, 10*time.Second); err != nil {
		t.Fatalf("wait for outbound pow sync: %v", err)
	}

	blobs, err := alice.storage.ListSyncBlobsByStreamPrefix(ctx, "")
	if err != nil {
		t.Fatalf("list sync blobs: %v", err)
	}
	if len(blobs) != 1 {
		t.Fatalf("expected 1 sync blob, got %d", len(blobs))
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		root, err := alice.syncWorker.GetMessageIndexRoot(ctx)
		if err != nil {
			t.Fatalf("get root: %v", err)
		}
		if root.Hash() == initialRootID {
			time.Sleep(25 * time.Millisecond)
			continue
		}

		results, err := alice.syncWorker.GetSyncBlobs(ctx, []proto.SyncBlobID{blobs[0].BlobID})
		if err != nil {
			t.Fatalf("get submitted sync blob: %v", err)
		}
		if len(results) == 1 && results[0] != nil {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}

	t.Fatal("timed out waiting for outbox-produced sync blob to reach sync source worker")
}

func TestSyncSourceWorkerImportsLocalInboxMessageFromFreshBlob(t *testing.T) {
	skipPowTestInShortMode(t)
	t.Parallel()

	ctx := context.Background()
	alice := newTestService(t)
	defer func() { _ = alice.Close() }()

	bob := newTestService(t)
	defer func() { _ = bob.Close() }()

	aliceAccount, err := alice.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("alice init: %v", err)
	}
	bobAccount, err := createTestAccountWithPolicy(ctx, bob, t, "bob", proto.AddressPolicyAckExpected)
	if err != nil {
		t.Fatalf("bob init: %v", err)
	}

	message, err := alice.SendTextMessage(ctx, *aliceAccount, mustParseRecipient(t, bobAccount.Address), "hello imported", 2*time.Hour)
	if err != nil {
		t.Fatalf("send text: %v", err)
	}
	if !message.ReliableDelivery {
		t.Fatal("expected outbound message to require reliable delivery")
	}
	if err := waitForMessageState(ctx, alice, message.ID, model.MessageStatePowSynced, 10*time.Second); err != nil {
		t.Fatalf("wait for outbound pow sync: %v", err)
	}

	remoteBlobs, err := alice.storage.ListSyncBlobsByStreamPrefix(ctx, bobAccount.StreamID.Hex())
	if err != nil {
		t.Fatalf("list sender blobs: %v", err)
	}
	if len(remoteBlobs) != 1 {
		t.Fatalf("expected 1 sender blob, got %d", len(remoteBlobs))
	}

	sourceID := "remote-import-source"
	testSource := &recursiveSyncTestSource{
		id: sourceID,
		blobs: map[proto.SyncBlobID]model.SyncBlob{
			remoteBlobs[0].BlobID: remoteBlobs[0],
		},
	}
	leaf := proto.MessageIndexLeaf{
		SyncBlobID: remoteBlobs[0].BlobID,
		TTL:        remoteBlobs[0].ExpiresAt,
	}
	configAtUnix := bob.syncWorker.configAtUnix
	if err := importLeaf(ctx, configAtUnix, leaf, &source{Source: testSource, rating: 1}, &source{Source: bob.syncWorker}); err != nil {
		t.Fatalf("import leaf: %v", err)
	}
	if err = importLeaf(ctx, configAtUnix, leaf, &source{Source: testSource, rating: 1}, &source{Source: bob.syncWorker}); err != nil {
		t.Fatalf("re-import leaf: %v", err)
	}

	inbox, err := bob.storage.ListMessagesByRecipientAddress(ctx, bobAccount.Address)
	if err != nil {
		t.Fatalf("list inbox: %v", err)
	}
	if len(inbox) != 1 {
		t.Fatalf("expected exactly one imported inbox message, got %d", len(inbox))
	}

	imported := inbox[0]
	if imported.ID != message.ID {
		t.Fatalf("imported message id = %s, want %s", imported.ID, message.ID)
	}
	if imported.SenderAddress != aliceAccount.Address {
		t.Fatalf("sender address = %q, want %q", imported.SenderAddress, aliceAccount.Address)
	}
	if imported.RecipientAddress != bobAccount.Address {
		t.Fatalf("recipient address = %q, want %q", imported.RecipientAddress, bobAccount.Address)
	}
	if imported.State != model.MessageStateReceived {
		t.Fatalf("state = %q, want %q", imported.State, model.MessageStateReceived)
	}
	if imported.IsRead {
		t.Fatal("expected imported message to be unread")
	}
	if !imported.ReliableDelivery {
		t.Fatal("expected imported message to have reliable delivery")
	}
	if imported.PayloadType != proto.MessageTypePlain {
		t.Fatalf("payload type = %d, want %d", imported.PayloadType, proto.MessageTypePlain)
	}
	if string(imported.Payload) != "hello imported" {
		t.Fatalf("payload = %q, want %q", string(imported.Payload), "hello imported")
	}

	ackBlobs, err := bob.storage.ListSyncBlobsByStreamPrefix(ctx, aliceAccount.StreamID.Hex())
	if err != nil {
		t.Fatalf("list ack blobs: %v", err)
	}
	if len(ackBlobs) != 1 {
		t.Fatalf("expected exactly one ack blob, got %d", len(ackBlobs))
	}

	ackSource := &recursiveSyncTestSource{
		id: "ack-import-source",
		blobs: map[proto.SyncBlobID]model.SyncBlob{
			ackBlobs[0].BlobID: ackBlobs[0],
		},
	}
	ackLeaf := proto.MessageIndexLeaf{
		SyncBlobID: ackBlobs[0].BlobID,
		TTL:        ackBlobs[0].ExpiresAt,
	}
	if err := importLeaf(ctx, alice.syncWorker.configAtUnix, ackLeaf, &source{Source: ackSource, rating: 1}, &source{Source: alice.syncWorker}); err != nil {
		t.Fatalf("import ack leaf: %v", err)
	}
	acked, err := alice.storage.GetMessageByID(ctx, message.ID)
	if err != nil {
		t.Fatalf("get acked outbound message: %v", err)
	}
	if acked == nil {
		t.Fatal("expected outbound message to remain stored")
	}
	if acked.State != model.MessageStateDelivered {
		t.Fatalf("acked message state = %q, want %q", acked.State, model.MessageStateDelivered)
	}
}

func TestNewServiceCreatesPrivateStoragePermissions(t *testing.T) {
	t.Parallel()

	workdir := filepath.Join(t.TempDir(), "secure-workdir")
	service := newTestServiceWithWorkdir(t, workdir)
	defer func() { _ = service.Close() }()

	dirInfo, err := os.Stat(workdir)
	if err != nil {
		t.Fatalf("stat workdir: %v", err)
	}
	if got, want := dirInfo.Mode().Perm(), os.FileMode(0o700); got != want {
		t.Fatalf("workdir mode = %o, want %o", got, want)
	}

	dbInfo, err := os.Stat(filepath.Join(workdir, db.FileName))
	if err != nil {
		t.Fatalf("stat db file: %v", err)
	}
	if got, want := dbInfo.Mode().Perm(), os.FileMode(0o600); got != want {
		t.Fatalf("db file mode = %o, want %o", got, want)
	}
}

func makeTestSyncBlob(t *testing.T, streamID proto.StreamID, expiresAt uint32) model.SyncBlob {
	t.Helper()

	encryptedPayload, err := (proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          3600,
		ExpiresTime:  expiresAt,
		StreamNumber: streamID,
		Payload:      []byte("test-payload"),
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal encrypted message: %v", err)
	}

	blobPayload, err := (proto.PowEnvelope{
		Version:   proto.PowEnvelopeVersionV1,
		Algorithm: proto.PowAlgorithmVDFRSA,
		Object:    encryptedPayload,
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal pow envelope: %v", err)
	}

	return model.SyncBlob{
		BlobID:    proto.DeriveSyncBlobID(streamID, blobPayload),
		Blob:      blobPayload,
		Source:    model.SyncBlobSourceLocal,
		ExpiresAt: expiresAt,
	}
}
