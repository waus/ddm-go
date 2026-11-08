package main

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

// Benchmark proofs are isolated from production validation.
func validateFakeBlob(data []byte) (proto.SyncBlobID, proto.EncryptedMessage, error) {
	var id proto.SyncBlobID
	envelope, err := (proto.PowEnvelope{}).FromBytes(data)
	if err != nil {
		return id, proto.EncryptedMessage{}, err
	}
	if envelope.Y != [proto.PowProofComponentSize]byte{} || envelope.Pi != [proto.PowProofComponentSize]byte{} {
		return id, proto.EncryptedMessage{}, fmt.Errorf("benchmark proof must be all zero")
	}
	if envelope.Version != proto.PowEnvelopeVersionV1 || envelope.Algorithm != proto.PowAlgorithmVDFRSA {
		return id, proto.EncryptedMessage{}, fmt.Errorf("unsupported envelope")
	}
	canonical, err := envelope.MarshalCBOR()
	if err != nil || !bytes.Equal(data, canonical) {
		return id, proto.EncryptedMessage{}, fmt.Errorf("noncanonical envelope")
	}
	message, err := (proto.EncryptedMessage{}).FromBytes(envelope.Object)
	if err != nil {
		return id, message, err
	}
	canonical, err = message.MarshalCBOR()
	if err != nil || !bytes.Equal(envelope.Object, canonical) {
		return id, message, fmt.Errorf("noncanonical message")
	}
	if message.Version != proto.EncryptedMessageVersionV1 || len(message.Payload) == 0 || len(message.Payload) > proto.MaxMessagePayloadBytes {
		return id, message, fmt.Errorf("invalid message payload or version")
	}
	if _, err = proto.BlobCreatedAtUnix(message); err != nil {
		return id, message, err
	}
	now := uint32(time.Now().Unix())
	if message.ExpiresTime <= now {
		return id, message, proto.ErrSyncBlobExpired
	}
	if uint64(message.ExpiresTime) > uint64(now)+uint64(message.TTL) {
		return id, message, fmt.Errorf("message created in future")
	}
	return proto.DeriveSyncBlobID(message.StreamNumber, data), message, nil
}

type benchmarkConfigs struct{}

func (benchmarkConfigs) Records() []proto.ConfigRecord {
	return []proto.ConfigRecord{[]byte(benchmarkConfig)}
}
func (benchmarkConfigs) AddRecord(_ context.Context, record proto.ConfigRecord) error {
	if !bytes.Equal(record, []byte(benchmarkConfig)) {
		return fmt.Errorf("foreign benchmark config")
	}
	return nil
}
