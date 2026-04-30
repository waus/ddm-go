package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/waus/ddm-go/pkg/encryption"
	"github.com/waus/ddm-go/pkg/model"
	"github.com/waus/ddm-go/pkg/pow"
	"github.com/waus/ddm-go/pkg/proto"

	"github.com/google/uuid"
)

// SendTextMessage stores a local outbound plain-text message and queues it for background PoW/blob processing.
func (a *App) SendTextMessage(
	ctx context.Context,
	sender model.Account,
	recipient proto.Address,
	text string,
	ttl time.Duration,
) (*model.Message, error) {
	if strings.TrimSpace(text) == "" {
		return nil, fmt.Errorf("message text must not be empty")
	}
	return a.sendMessage(ctx, sender, recipient, []byte(text), proto.MessageTypePlain, ttl)
}

// SendMarkdownMessage stores a local outbound markdown message and queues it for background PoW/blob processing.
func (a *App) SendMarkdownMessage(
	ctx context.Context,
	sender model.Account,
	recipient proto.Address,
	markdown string,
	ttl time.Duration,
) (*model.Message, error) {
	if strings.TrimSpace(markdown) == "" {
		return nil, fmt.Errorf("message markdown must not be empty")
	}
	return a.sendMessage(ctx, sender, recipient, []byte(markdown), proto.MessageTypeMarkdown, ttl)
}

func (a *App) sendMessage(
	ctx context.Context,
	sender model.Account,
	recipient proto.Address,
	payload []byte,
	payloadType proto.MessageType,
	ttl time.Duration,
) (*model.Message, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("ttl must be positive")
	}
	if len(payload) == 0 {
		return nil, fmt.Errorf("message payload must not be empty")
	}
	if len(payload) > proto.MaxMessagePayloadBytes {
		return nil, fmt.Errorf("message too large: max %d bytes", proto.MaxMessagePayloadBytes)
	}
	switch payloadType {
	case proto.MessageTypePlain, proto.MessageTypeMarkdown:
	default:
		return nil, fmt.Errorf("unsupported payload type %d", payloadType)
	}

	senderAddressRaw := strings.TrimSpace(sender.Address)
	if senderAddressRaw == "" {
		return nil, fmt.Errorf("sender address must not be empty")
	}
	senderAddressParsed, err := proto.ParseAddress(senderAddressRaw)
	if err != nil {
		return nil, fmt.Errorf("sender address: %w", err)
	}
	senderAddress := senderAddressParsed.String()
	localSender, err := a.storage.GetAccountByAddress(ctx, senderAddress)
	if err != nil {
		return nil, err
	}
	if localSender == nil {
		return nil, fmt.Errorf("sender address not found in local db")
	}

	createdAt := time.Now().UTC()
	ttlSeconds := int64(ttl / time.Second)
	if ttlSeconds <= 0 {
		ttlSeconds = 1
	}
	expiresAt := createdAt.Add(time.Duration(ttlSeconds) * time.Second)
	recipientAddress := recipient.String()
	messageID, err := generateMessageID(localSender.Address, recipientAddress, createdAt)
	if err != nil {
		return nil, err
	}
	localMessage := model.Message{
		ID:               messageID,
		SenderAddress:    localSender.Address,
		RecipientAddress: recipientAddress,
		CreatedAt:        createdAt,
		UpdatedAt:        createdAt,
		ExpiresAt:        expiresAt,
		IsRead:           true,
		TTLSeconds:       ttlSeconds,
		PayloadType:      payloadType,
		Payload:          payload,
		State:            model.MessageStateCreated,
		ReliableDelivery: recipient.RequiresACK(),
		StreamID:         recipient.StreamID(),
	}
	if err := a.storage.InsertMessage(ctx, localMessage); err != nil {
		return nil, err
	}
	if err := a.ensureDiscoveredContact(ctx, localSender.Address, recipientAddress); err != nil {
		return nil, err
	}
	a.outboxQueue <- localMessage.ID
	return &localMessage, nil
}

func (a *App) processOutboxMessage(ctx context.Context, messageID uuid.UUID) error {
	message, err := a.storage.GetMessageByID(ctx, messageID)
	if err != nil {
		return err
	}
	if message == nil || message.State != model.MessageStateCreated {
		return nil
	}
	return a.publishStoredMessage(ctx, *message, model.MessageStatePowSynced)
}

func (a *App) retryReliableDeliveryMessage(ctx context.Context, message model.Message) error {
	if message.State != model.MessageStatePowSynced || !message.ReliableDelivery {
		return nil
	}
	return a.publishStoredMessage(ctx, message, model.MessageStatePowSynced)
}

func (a *App) publishStoredMessage(ctx context.Context, message model.Message, finalState string) error {
	a.publishMu.Lock()
	defer a.publishMu.Unlock()

	senderAddress, err := proto.ParseAddress(message.SenderAddress)
	if err != nil {
		return fmt.Errorf("parse sender address for message %s: %w", message.ID, err)
	}
	recipientAddress, err := proto.ParseAddress(message.RecipientAddress)
	if err != nil {
		return fmt.Errorf("parse recipient address for message %s: %w", message.ID, err)
	}
	sender, err := a.storage.GetAccountByAddress(ctx, senderAddress.String())
	if err != nil {
		return err
	}
	if sender == nil {
		return fmt.Errorf("sender account not found for message %s", message.ID)
	}
	publishNow := time.Now().UTC()
	powTTLSeconds, expiresAt := deriveMessagePublishTTL(publishNow, message.TTLSeconds)

	var ackData []byte
	if recipientAddress.RequiresACK() {
		ackMessageID, err := generateMessageID(senderAddress.String(), senderAddress.String(), publishNow)
		if err != nil {
			return err
		}
		ackTTLSeconds, ackExpiresAt := deriveAckJitteredTTL(publishNow, powTTLSeconds, expiresAt)
		ackPayload := append([]byte(nil), message.ID[:]...)
		ackBlob, err := a.buildPowEnvelopePayload(
			ackMessageID,
			senderAddress,
			sender.PrivateKey,
			senderAddress,
			proto.MessageTypeAck,
			ackPayload,
			nil,
			ackTTLSeconds,
			ackExpiresAt,
		)
		if err != nil {
			return fmt.Errorf("build ack payload for message %s: %w", message.ID, err)
		}
		ackData = ackBlob.Payload
	}

	messageBlob, err := a.buildPowEnvelopePayload(
		message.ID,
		senderAddress,
		sender.PrivateKey,
		recipientAddress,
		message.PayloadType,
		message.Payload,
		ackData,
		powTTLSeconds,
		expiresAt,
	)
	if err != nil {
		return fmt.Errorf("build pow envelope for message %s: %w", message.ID, err)
	}
	expiresAtSeconds, err := toUnixSeconds(expiresAt)
	if err != nil {
		return fmt.Errorf("message expires_at: %w", err)
	}
	blobID := proto.DeriveSyncBlobID(recipientAddress.StreamID(), messageBlob.Payload)
	syncBlob := model.SyncBlob{
		BlobID:    blobID,
		Blob:      messageBlob.Payload,
		Source:    model.SyncBlobSourceLocal,
		ExpiresAt: expiresAtSeconds,
	}
	_, err = a.storage.InsertSyncBlob(ctx, syncBlob)
	if err != nil {
		return err
	}
	if err := a.syncWorker.addBlob(syncBlob); err != nil && !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		return fmt.Errorf("submit sync blob %s to sync worker: %w", syncBlob.BlobID.Hex(), err)
	}
	updatedAt := time.Now().UTC()
	if err := a.storage.UpdateMessageExpiry(ctx, message.ID, expiresAt, updatedAt); err != nil {
		return err
	}
	if message.State != finalState {
		if err := a.storage.UpdateMessageState(ctx, message.ID, finalState); err != nil {
			return err
		}
	}
	slog.Info(
		"message moved to pow synced",
		"message_id",
		message.ID.String(),
		"stream_id",
		recipientAddress.StreamID().Hex(),
		"pow_raw_score",
		messageBlob.RawScore,
		"pow_scale_divisor",
		messageBlob.ScaleDivisor,
		"pow_difficulty",
		messageBlob.Difficulty,
		"pow_elapsed_ms",
		messageBlob.Elapsed.Milliseconds(),
	)
	return nil
}

// PublishEphemeralRandomMessage creates and stores a local random sync blob without creating a message record.
func (a *App) PublishEphemeralRandomMessage(ctx context.Context) (*model.SyncBlob, error) {
	return a.publishEphemeralRandomMessage(ctx, noiseGeneratorTTL, noiseGeneratorMinBytes, noiseGeneratorMaxBytes)
}

func (a *App) publishEphemeralRandomMessage(
	ctx context.Context,
	ttl time.Duration,
	minPayloadBytes int,
	maxPayloadBytes int,
) (*model.SyncBlob, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("ttl must be positive")
	}
	if minPayloadBytes <= 0 {
		return nil, fmt.Errorf("min payload bytes must be positive")
	}
	if maxPayloadBytes < minPayloadBytes {
		return nil, fmt.Errorf("max payload bytes %d must be >= min payload bytes %d", maxPayloadBytes, minPayloadBytes)
	}
	if maxPayloadBytes > proto.MaxMessagePayloadBytes {
		return nil, fmt.Errorf("max payload bytes %d exceeds limit %d", maxPayloadBytes, proto.MaxMessagePayloadBytes)
	}

	a.publishMu.Lock()
	defer a.publishMu.Unlock()

	createdAt := time.Now().UTC()
	powTTL, expiresTTL := deriveJitteredTTLs(ttl)
	powTTLSeconds := int64(powTTL / time.Second)
	if powTTLSeconds <= 0 {
		powTTLSeconds = 1
	}
	expiresAt := createdAt.Add(expiresTTL)

	senderPublicKey, senderPrivateKey, err := encryption.NewAccountKeys()
	if err != nil {
		return nil, err
	}
	senderAddress, err := proto.NewAddressV1(senderPublicKey, 0)
	if err != nil {
		return nil, err
	}
	recipientPublicKey, _, err := encryption.NewAccountKeys()
	if err != nil {
		return nil, err
	}
	recipientAddress, err := proto.NewAddressV1(recipientPublicKey, 0)
	if err != nil {
		return nil, err
	}
	messageID, err := generateMessageID(senderAddress.String(), recipientAddress.String(), createdAt)
	if err != nil {
		return nil, err
	}
	payloadLength, err := randomIntInclusive(minPayloadBytes, maxPayloadBytes)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, payloadLength)
	if _, err := rand.Read(payload); err != nil {
		return nil, fmt.Errorf("random noise payload: %w", err)
	}

	messageBlob, err := a.buildPowEnvelopePayload(
		messageID,
		senderAddress,
		senderPrivateKey,
		recipientAddress,
		proto.MessageTypeBinary,
		payload,
		nil,
		powTTLSeconds,
		expiresAt,
	)
	if err != nil {
		return nil, fmt.Errorf("build noise pow envelope: %w", err)
	}
	expiresAtSeconds, err := toUnixSeconds(expiresAt)
	if err != nil {
		return nil, fmt.Errorf("noise expires_at: %w", err)
	}
	syncBlob := model.SyncBlob{
		BlobID:    proto.DeriveSyncBlobID(recipientAddress.StreamID(), messageBlob.Payload),
		Blob:      messageBlob.Payload,
		Source:    model.SyncBlobSourceLocal,
		ExpiresAt: expiresAtSeconds,
	}
	if _, err := a.storage.InsertSyncBlob(ctx, syncBlob); err != nil {
		return nil, err
	}
	if err := a.syncWorker.addBlob(syncBlob); err != nil && !errors.Is(err, proto.ErrSyncSourceUnavailable) {
		return nil, fmt.Errorf("submit noise sync blob %s to sync worker: %w", syncBlob.BlobID.Hex(), err)
	}
	slog.Info(
		"noise blob published",
		"stream_id",
		recipientAddress.StreamID().Hex(),
		"payload_bytes",
		payloadLength,
		"pow_raw_score",
		messageBlob.RawScore,
		"pow_scale_divisor",
		messageBlob.ScaleDivisor,
		"pow_difficulty",
		messageBlob.Difficulty,
		"pow_elapsed_ms",
		messageBlob.Elapsed.Milliseconds(),
	)
	return &syncBlob, nil
}

func randomIntInclusive(minValue int, maxValue int) (int, error) {
	if maxValue < minValue {
		return 0, fmt.Errorf("max value %d must be >= min value %d", maxValue, minValue)
	}
	span := int64(maxValue) - int64(minValue) + 1
	n, err := rand.Int(rand.Reader, big.NewInt(span))
	if err != nil {
		return 0, fmt.Errorf("random int: %w", err)
	}
	return minValue + int(n.Int64()), nil
}

func deriveMessagePublishTTL(now time.Time, baseTTLSeconds int64) (int64, time.Time) {
	base := time.Duration(baseTTLSeconds) * time.Second
	if base <= 0 {
		base = time.Second
	}
	powTTL, expiresTTL := deriveJitteredTTLs(base)
	powTTLSeconds := int64(powTTL / time.Second)
	if powTTLSeconds <= 0 {
		powTTLSeconds = 1
	}
	return powTTLSeconds, now.Add(expiresTTL)
}

type preparedPowEnvelopePayload struct {
	Payload      []byte
	RawScore     uint64
	ScaleDivisor uint64
	Difficulty   uint64
	Elapsed      time.Duration
}

func (a *App) buildPowEnvelopePayload(
	messageID uuid.UUID,
	senderAddress proto.Address,
	senderPrivateKey []byte,
	recipientAddress proto.Address,
	messageType proto.MessageType,
	messagePayload []byte,
	ackData []byte,
	ttlSeconds int64,
	expiresAt time.Time,
) (preparedPowEnvelopePayload, error) {
	unencrypted := proto.UnencryptedMessageData{
		Magic:       proto.UnencryptedMessageMagic,
		Version:     proto.UnencryptedMessageVersionV1,
		MessageID:   [16]byte(messageID),
		Sender:      senderAddress,
		MessageType: messageType,
		Message:     append([]byte(nil), messagePayload...),
		AckData:     append([]byte(nil), ackData...),
	}
	if err := unencrypted.Sign(senderPrivateKey); err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("sign message: %w", err)
	}
	unencryptedPayload, err := unencrypted.MarshalCBOR()
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("serialize unencrypted payload: %w", err)
	}

	ciphertext, err := encryption.EncryptForRecipient(recipientAddress.Pubkey[:], unencryptedPayload)
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("encrypt payload: %w", err)
	}
	if ttlSeconds < 1 || ttlSeconds > math.MaxUint32 {
		return preparedPowEnvelopePayload{}, fmt.Errorf("message ttl seconds out of range: %d", ttlSeconds)
	}
	expiresAtSeconds, err := toUnixSeconds(expiresAt)
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("message expires_at: %w", err)
	}
	encrypted := proto.EncryptedMessage{
		Version:      proto.EncryptedMessageVersionV1,
		TTL:          uint32(ttlSeconds),
		ExpiresTime:  expiresAtSeconds,
		StreamNumber: recipientAddress.StreamID(),
		Payload:      ciphertext,
	}
	encryptedPayload, err := encrypted.MarshalCBOR()
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("serialize encrypted payload: %w", err)
	}
	powInputHash, err := encrypted.PowInputHash()
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("build pow input hash: %w", err)
	}

	configTime, err := proto.BlobCreatedAtUnix(encrypted)
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("resolve message config time: %w", err)
	}
	configState, err := a.configs.ConfigAtUnix(int64(configTime))
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("resolve message config: %w", err)
	}
	activeConfig := configState.ConfigV1Core
	ttl := time.Duration(ttlSeconds) * time.Second
	powRawScore := pow.CalculateRawScore(activeConfig.PowBaseTarget, ttl, len(encryptedPayload))
	powDifficulty := pow.ScaleDifficulty(powRawScore, activeConfig.PowScaleDivisor)
	powEnvelope := proto.PowEnvelope{
		Version:   proto.PowEnvelopeVersionV1,
		Algorithm: proto.PowAlgorithmVDFRSA,
		Object:    encryptedPayload,
	}

	slog.Info(
		"processing message",
		"message_id",
		messageID.String(),
		"pow_raw_score",
		powRawScore,
		"pow_scale_divisor",
		activeConfig.PowScaleDivisor,
		"pow_difficulty",
		powDifficulty,
	)
	powResult, err := a.powWorker.SolveProof(powInputHash[:], activeConfig.PowModulus, powDifficulty)
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("solve vdf proof: %w", err)
	}
	powEnvelope.Y = powResult.Y
	powEnvelope.Pi = powResult.Pi
	blobPayload, err := powEnvelope.MarshalCBOR()
	if err != nil {
		return preparedPowEnvelopePayload{}, fmt.Errorf("serialize pow envelope: %w", err)
	}
	return preparedPowEnvelopePayload{
		Payload:      blobPayload,
		RawScore:     powRawScore,
		ScaleDivisor: activeConfig.PowScaleDivisor,
		Difficulty:   powDifficulty,
		Elapsed:      powResult.Elapsed,
	}, nil
}

func generateMessageID(sender, recipient string, createdAt time.Time) (uuid.UUID, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return uuid.UUID{}, fmt.Errorf("random message id: %w", err)
	}
	h := sha256.New()
	_, _ = h.Write([]byte(sender))
	_, _ = h.Write([]byte(recipient))
	_, _ = h.Write([]byte(createdAt.UTC().Format(time.RFC3339Nano)))
	_, _ = h.Write(random)
	sum := h.Sum(nil)
	return uuid.FromBytes(sum[:16])
}
