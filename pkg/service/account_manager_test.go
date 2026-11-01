package service

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/db"
	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"
)

func TestAccountManagerCreateAccountUpdatesCacheAfterStorageInsert(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	storage := openAccountManagerTestStorage(t)
	defer func() { _ = storage.Close() }()

	manager, err := newAccountManager(ctx, storage)
	if err != nil {
		t.Fatalf("new account manager: %v", err)
	}

	account := mustBuildAccountForManagerTest(t, "alice", 0)
	created, err := manager.CreateAccount(ctx, account)
	if err != nil {
		t.Fatalf("create account: %v", err)
	}

	cached, ok := manager.AccountByAddress(created.Address)
	if !ok {
		t.Fatal("expected created account in cache")
	}
	if cached.ID != created.ID {
		t.Fatalf("cached account id = %d, want %d", cached.ID, created.ID)
	}
	if len(manager.ListAccounts()) != 1 {
		t.Fatalf("cached accounts count = %d, want 1", len(manager.ListAccounts()))
	}
}

func TestAccountManagerDecryptImportedMessageTriesAllAccountsForStream(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	storage := openAccountManagerTestStorage(t)
	defer func() { _ = storage.Close() }()

	const sharedStreamID = proto.StreamID(0x10203040)
	first := mustBuildAccountForManagerTest(t, "first", 0)
	first.StreamID = sharedStreamID
	second := mustBuildAccountForManagerTest(t, "second", 0)
	second.StreamID = sharedStreamID
	if _, err := storage.CreateAccount(ctx, first); err != nil {
		t.Fatalf("insert first account: %v", err)
	}
	storedSecond, err := storage.CreateAccount(ctx, second)
	if err != nil {
		t.Fatalf("insert second account: %v", err)
	}

	manager, err := newAccountManager(ctx, storage)
	if err != nil {
		t.Fatalf("new account manager: %v", err)
	}
	sender := mustBuildAccountForManagerTest(t, "sender", 0)
	senderAddress, err := proto.ParseAddress(sender.Address)
	if err != nil {
		t.Fatalf("parse sender address: %v", err)
	}

	unencrypted := proto.UnencryptedMessageData{
		Magic:       proto.UnencryptedMessageMagic,
		Version:     proto.UnencryptedMessageVersionV1,
		MessageID:   [16]byte{1, 2, 3},
		Sender:      senderAddress,
		MessageType: proto.MessageTypePlain,
		Message:     []byte("hello"),
	}
	if err := unencrypted.Sign(sender.PrivateKey); err != nil {
		t.Fatalf("sign message: %v", err)
	}
	plaintext, err := unencrypted.MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal unencrypted message: %v", err)
	}
	ciphertext, err := encryption.EncryptForRecipient(storedSecond.PublicKey, plaintext)
	if err != nil {
		t.Fatalf("encrypt message: %v", err)
	}

	decrypted, ok := manager.DecryptImportedMessage(proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          3600,
		ExpiresTime:  uint32(time.Now().Add(time.Hour).Unix()),
		StreamNumber: sharedStreamID,
		Payload:      ciphertext,
	})
	if !ok {
		t.Fatal("expected message to decrypt with second account")
	}
	if decrypted.account.ID != storedSecond.ID {
		t.Fatalf("decrypted account id = %d, want %d", decrypted.account.ID, storedSecond.ID)
	}
	if string(decrypted.decrypted.Message) != "hello" {
		t.Fatalf("decrypted payload = %q, want hello", decrypted.decrypted.Message)
	}
}

func openAccountManagerTestStorage(t *testing.T) *db.Storage {
	t.Helper()
	storage, err := db.OpenStorage(filepath.Join(t.TempDir(), db.FileName))
	if err != nil {
		t.Fatalf("open test storage: %v", err)
	}
	return storage
}

func mustBuildAccountForManagerTest(t *testing.T, name string, policy uint8) model.Account {
	t.Helper()
	publicKey, privateKey, err := encryption.NewAccountKeys()
	if err != nil {
		t.Fatalf("new account keys: %v", err)
	}
	address, err := proto.NewAddressV1(publicKey, policy)
	if err != nil {
		t.Fatalf("new account address: %v", err)
	}
	return model.Account{
		Name:       name,
		Address:    address.String(),
		PublicKey:  publicKey,
		PrivateKey: privateKey,
		StreamID:   address.StreamID(),
		CreatedAt:  time.Now().UTC(),
	}
}
