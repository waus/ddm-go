package service

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/google/uuid"
)

func (a *App) processImportedEncryptedMessage(
	ctx context.Context,
	encrypted proto.EncryptedMessage,
) error {
	accounts, err := a.storage.ListAccountsByStreamID(ctx, encrypted.StreamNumber)
	if err != nil {
		return err
	}
	if len(accounts) == 0 {
		return nil
	}

	for _, account := range accounts {
		if account.StreamID != encrypted.StreamNumber {
			continue
		}

		handled, err := a.tryStoreImportedMessageForAccount(ctx, account, encrypted)
		if err != nil {
			return err
		}
		if handled {
			return nil
		}
	}
	return nil
}

func (a *App) tryStoreImportedMessageForAccount(
	ctx context.Context,
	account model.Account,
	encrypted proto.EncryptedMessage,
) (bool, error) {
	plaintext, err := encryption.DecryptWithPrivateKey(account.PrivateKey, encrypted.Payload)
	if err != nil {
		return false, nil
	}

	decrypted, err := (proto.UnencryptedMessageData{}).FromBytes(plaintext)
	if err != nil {
		return false, nil
	}
	if err := decrypted.Validate(); err != nil {
		return false, nil
	}

	messageID, err := uuid.FromBytes(decrypted.MessageID[:])
	if err != nil {
		return false, err
	}

	if decrypted.MessageType == proto.MessageTypeAck {
		return true, a.processAckMessage(ctx, account, decrypted)
	}

	existing, err := a.storage.GetMessageByID(ctx, messageID)
	if err != nil {
		return false, err
	}
	if existing != nil {
		if len(decrypted.AckData) > 0 {
			if err := a.storage.MarkMessageReliableDelivery(ctx, messageID); err != nil {
				return false, err
			}
			a.publishEmbeddedAckForStoredMessage(ctx, decrypted.AckData, *existing, decrypted.Sender, account)
		}
		return true, nil
	}

	receivedAt := time.Now().UTC()
	recipientAddress, err := proto.ParseAddress(account.Address)
	if err != nil {
		return false, err
	}
	inbound := model.Message{
		ID:               messageID,
		SenderAddress:    decrypted.Sender.String(),
		RecipientAddress: account.Address,
		CreatedAt:        receivedAt,
		UpdatedAt:        receivedAt,
		ExpiresAt:        time.Unix(int64(encrypted.ExpiresTime), 0).UTC(),
		IsRead:           false,
		TTLSeconds:       int64(encrypted.TTL),
		PayloadType:      decrypted.MessageType,
		Payload:          append([]byte(nil), decrypted.Message...),
		State:            model.MessageStateReceived,
		ReliableDelivery: len(decrypted.AckData) > 0 || recipientAddress.RequiresACK(),
		StreamID:         encrypted.StreamNumber,
	}
	if err := a.storage.InsertMessage(ctx, inbound); err != nil {
		return false, err
	}
	if err := a.ensureDiscoveredContact(ctx, account.Address, decrypted.Sender.String()); err != nil {
		return false, err
	}
	if len(decrypted.AckData) > 0 {
		a.publishEmbeddedAckForStoredMessage(ctx, decrypted.AckData, inbound, decrypted.Sender, account)
	}
	return true, nil
}

func (a *App) processAckMessage(
	ctx context.Context,
	account model.Account,
	decrypted proto.UnencryptedMessageData,
) error {
	if decrypted.Sender.String() != account.Address {
		return nil
	}
	ackedMessageID, err := uuid.FromBytes(decrypted.Message)
	if err != nil {
		return err
	}
	ackedMessage, err := a.storage.GetMessageByID(ctx, ackedMessageID)
	if err != nil {
		return err
	}
	if ackedMessage == nil || ackedMessage.SenderAddress != account.Address {
		return nil
	}
	if err := a.storage.MarkMessageReliableDelivery(ctx, ackedMessageID); err != nil {
		return err
	}
	return a.storage.UpdateMessageState(ctx, ackedMessageID, model.MessageStateDelivered)
}

func (a *App) publishEmbeddedAckForStoredMessage(
	ctx context.Context,
	blobPayload []byte,
	stored model.Message,
	sender proto.Address,
	recipient model.Account,
) {
	if stored.SenderAddress != sender.String() ||
		stored.RecipientAddress != recipient.Address ||
		stored.PayloadType == proto.MessageTypeAck {
		slog.Debug("ignore embedded ack without matching stored message", "message_id", stored.ID.String())
		return
	}

	blobID, encrypted, err := a.validateSyncBlob(blobPayload)
	if err != nil {
		slog.Debug("ignore invalid embedded ack blob", "error", err)
		return
	}
	ackBlob := model.SyncBlob{
		BlobID:    blobID,
		Blob:      append([]byte(nil), blobPayload...),
		Source:    model.SyncBlobSourceLocal,
		ExpiresAt: encrypted.ExpiresTime,
	}
	inserted, err := a.storage.InsertSyncBlob(ctx, ackBlob)
	if err != nil {
		slog.Debug("store embedded ack blob", "blob_id", blobID.Hex(), "error", err)
		return
	}
	if !inserted {
		return
	}
	if err := a.syncWorker.addBlob(ackBlob); err != nil && !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		slog.Debug("submit embedded ack blob", "blob_id", blobID.Hex(), "error", err)
	}
}
