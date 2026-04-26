package service

import (
	"context"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
)

type unencryptedEnvelopeForTest struct {
	_          struct{} `cbor:",toarray"`
	Magic      uint32
	Version    uint8
	SignedBody []byte
}

func TestTryStoreImportedMessageForAccountRejectsInvalidUnencryptedMessage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	receiverService := newTestService(t)
	defer func() { _ = receiverService.Close() }()

	senderService := newTestService(t)
	defer func() { _ = senderService.Close() }()

	receiver, err := receiverService.CreateAccount(ctx, "receiver")
	if err != nil {
		t.Fatalf("init receiver: %v", err)
	}
	sender, err := senderService.CreateAccount(ctx, "sender")
	if err != nil {
		t.Fatalf("init sender: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*unencryptedEnvelopeForTest)
	}{
		{
			name: "magic",
			mutate: func(envelope *unencryptedEnvelopeForTest) {
				envelope.Magic = 0
			},
		},
		{
			name: "signature",
			mutate: func(envelope *unencryptedEnvelopeForTest) {
				envelope.SignedBody[len(envelope.SignedBody)-1] ^= 0x01
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encrypted := mustBuildImportedEncryptedMessageForTest(t, *receiver, *sender, tt.mutate)

			handled, err := receiverService.tryStoreImportedMessageForAccount(ctx, *receiver, encrypted)
			if err != nil {
				t.Fatalf("try store imported message: %v", err)
			}
			if handled {
				t.Fatalf("expected message with invalid %s to be ignored", tt.name)
			}

			inbox, err := receiverService.storage.ListMessagesByRecipientAddress(ctx, receiver.Address)
			if err != nil {
				t.Fatalf("list inbox: %v", err)
			}
			if len(inbox) != 0 {
				t.Fatalf("expected empty inbox after invalid %s, got %d messages", tt.name, len(inbox))
			}
		})
	}
}

func TestTryStoreImportedAckMarksOutboundMessageDelivered(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	service := newTestService(t)
	defer func() { _ = service.Close() }()

	account, err := service.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("init account: %v", err)
	}
	ackedMessageID := uuid.New()
	outbound := model.Message{
		ID:               ackedMessageID,
		SenderAddress:    account.Address,
		RecipientAddress: account.Address,
		CreatedAt:        time.Now().UTC(),
		ExpiresAt:        time.Now().UTC().Add(time.Hour),
		IsRead:           true,
		TTLSeconds:       3600,
		PayloadType:      proto.MessageTypePlain,
		Payload:          []byte("hello"),
		State:            model.MessageStatePowSynced,
		StreamID:         account.StreamID,
	}
	if err := service.storage.InsertMessage(ctx, outbound); err != nil {
		t.Fatalf("insert outbound message: %v", err)
	}

	encrypted := mustBuildEncryptedMessageForTest(
		t,
		*account,
		*account,
		proto.MessageTypeAck,
		append([]byte(nil), ackedMessageID[:]...),
		nil,
	)
	handled, err := service.tryStoreImportedMessageForAccount(ctx, *account, encrypted)
	if err != nil {
		t.Fatalf("try store imported ack: %v", err)
	}
	if !handled {
		t.Fatal("expected ack to be handled")
	}

	stored, err := service.storage.GetMessageByID(ctx, ackedMessageID)
	if err != nil {
		t.Fatalf("get acked message: %v", err)
	}
	if stored == nil {
		t.Fatal("expected acked message to remain stored")
	}
	if stored.State != model.MessageStateDelivered {
		t.Fatalf("state = %q, want %q", stored.State, model.MessageStateDelivered)
	}
	if !stored.ReliableDelivery {
		t.Fatal("expected ACK to mark message reliable")
	}
	messages, err := service.storage.ListMessages(ctx)
	if err != nil {
		t.Fatalf("list messages: %v", err)
	}
	if len(messages) != 1 {
		t.Fatalf("expected ack not to be inserted as a message, got %d messages", len(messages))
	}
}

func TestTryStoreImportedAckIgnoresUnexpectedSender(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	service := newTestService(t)
	defer func() { _ = service.Close() }()

	account, err := service.CreateAccount(ctx, "alice")
	if err != nil {
		t.Fatalf("init account: %v", err)
	}
	other, err := service.CreateAccount(ctx, "bob")
	if err != nil {
		t.Fatalf("init other account: %v", err)
	}
	ackedMessageID := uuid.New()
	outbound := model.Message{
		ID:               ackedMessageID,
		SenderAddress:    account.Address,
		RecipientAddress: other.Address,
		CreatedAt:        time.Now().UTC(),
		ExpiresAt:        time.Now().UTC().Add(time.Hour),
		IsRead:           true,
		TTLSeconds:       3600,
		PayloadType:      proto.MessageTypePlain,
		Payload:          []byte("hello"),
		State:            model.MessageStatePowSynced,
		StreamID:         other.StreamID,
	}
	if err := service.storage.InsertMessage(ctx, outbound); err != nil {
		t.Fatalf("insert outbound message: %v", err)
	}

	encrypted := mustBuildEncryptedMessageForTest(
		t,
		*account,
		*other,
		proto.MessageTypeAck,
		append([]byte(nil), ackedMessageID[:]...),
		nil,
	)
	handled, err := service.tryStoreImportedMessageForAccount(ctx, *account, encrypted)
	if err != nil {
		t.Fatalf("try store imported ack: %v", err)
	}
	if !handled {
		t.Fatal("expected decryptable ack to be handled")
	}

	stored, err := service.storage.GetMessageByID(ctx, ackedMessageID)
	if err != nil {
		t.Fatalf("get acked message: %v", err)
	}
	if stored == nil {
		t.Fatal("expected acked message to remain stored")
	}
	if stored.State != model.MessageStatePowSynced {
		t.Fatalf("state = %q, want %q", stored.State, model.MessageStatePowSynced)
	}
}

func mustBuildImportedEncryptedMessageForTest(
	t *testing.T,
	receiver model.Account,
	sender model.Account,
	mutate func(*unencryptedEnvelopeForTest),
) proto.EncryptedMessage {
	t.Helper()

	senderAddress := mustParseRecipient(t, sender.Address)
	unencrypted := proto.UnencryptedMessageData{
		Magic:       proto.UnencryptedMessageMagic,
		Version:     proto.UnencryptedMessageVersionV1,
		MessageID:   [16]byte{1, 2, 3, 4},
		Sender:      senderAddress,
		MessageType: proto.MessageTypePlain,
		Message:     []byte("hello imported"),
	}
	if err := unencrypted.Sign(sender.PrivateKey); err != nil {
		t.Fatalf("sign message: %v", err)
	}
	plaintext, err := unencrypted.MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal unencrypted message: %v", err)
	}

	var envelope unencryptedEnvelopeForTest
	if err := cbor.Unmarshal(plaintext, &envelope); err != nil {
		t.Fatalf("decode unencrypted envelope: %v", err)
	}
	mutate(&envelope)

	plaintext, err = marshalCanonicalCBORForTest(envelope)
	if err != nil {
		t.Fatalf("remarshal unencrypted envelope: %v", err)
	}
	ciphertext, err := encryption.EncryptForRecipient(receiver.PublicKey, plaintext)
	if err != nil {
		t.Fatalf("encrypt message: %v", err)
	}
	return proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          3600,
		ExpiresTime:  uint32(time.Now().UTC().Add(time.Hour).Unix()),
		StreamNumber: receiver.StreamID,
		Payload:      ciphertext,
	}
}

func mustBuildEncryptedMessageForTest(
	t *testing.T,
	receiver model.Account,
	sender model.Account,
	messageType proto.MessageType,
	message []byte,
	ackData []byte,
) proto.EncryptedMessage {
	t.Helper()

	senderAddress := mustParseRecipient(t, sender.Address)
	unencrypted := proto.UnencryptedMessageData{
		Magic:       proto.UnencryptedMessageMagic,
		Version:     proto.UnencryptedMessageVersionV1,
		MessageID:   [16]byte(uuid.New()),
		Sender:      senderAddress,
		MessageType: messageType,
		Message:     append([]byte(nil), message...),
		AckData:     append([]byte(nil), ackData...),
	}
	if err := unencrypted.Sign(sender.PrivateKey); err != nil {
		t.Fatalf("sign message: %v", err)
	}
	plaintext, err := unencrypted.MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal unencrypted message: %v", err)
	}
	ciphertext, err := encryption.EncryptForRecipient(receiver.PublicKey, plaintext)
	if err != nil {
		t.Fatalf("encrypt message: %v", err)
	}
	return proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          3600,
		ExpiresTime:  uint32(time.Now().UTC().Add(time.Hour).Unix()),
		StreamNumber: receiver.StreamID,
		Payload:      ciphertext,
	}
}

func marshalCanonicalCBORForTest(v any) ([]byte, error) {
	mode, err := cbor.CanonicalEncOptions().EncMode()
	if err != nil {
		return nil, err
	}
	return mode.Marshal(v)
}
