package proto

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/waus/ddm-go/pkg/pow"
)

// DeriveSyncBlobID builds the canonical sync-blob identifier from the stream ID
// and serialized blob payload.
func DeriveSyncBlobID(streamID StreamID, blobPayload []byte) SyncBlobID {
	sum := sha256.Sum256(blobPayload)
	var out SyncBlobID
	binary.BigEndian.PutUint32(out[:4], streamID.Uint32())
	copy(out[4:], sum[:])
	return out
}

// ParseAndValidateBlob decodes a serialized sync blob, validates the current
// wire format, and verifies PoW against the supplied runtime config.
func ParseAndValidateBlob(blobPayload []byte, currentConfig ConfigRuntime) (SyncBlobID, EncryptedMessage, error) {
	return parseAndValidateBlobAt(blobPayload, currentConfig, nowUnixSeconds(), func(modulus [PowModulusSize]byte, input []byte, difficulty uint64, y [PowProofComponentSize]byte, pi [PowProofComponentSize]byte) (bool, error) {
		return pow.Verify(modulus, input, difficulty, y, pi)
	})
}

func MustParseBlob(blobPayload []byte) EncryptedMessage {
	encrypted, err := ParseBlob(blobPayload)
	if err != nil {
		panic(err)
	}
	return encrypted
}

func ParseAndValidateBlobAtUnix(blobPayload []byte, currentConfig ConfigRuntime, currentTime uint32) (SyncBlobID, EncryptedMessage, error) {
	return parseAndValidateBlobAt(blobPayload, currentConfig, currentTime, func(modulus [PowModulusSize]byte, input []byte, difficulty uint64, y [PowProofComponentSize]byte, pi [PowProofComponentSize]byte) (bool, error) {
		return pow.Verify(modulus, input, difficulty, y, pi)
	})
}

func ParseBlob(blobPayload []byte) (EncryptedMessage, error) {
	powEnvelope, err := (PowEnvelope{}).FromBytes(blobPayload)
	if err != nil {
		return EncryptedMessage{}, err
	}
	return (EncryptedMessage{}).FromBytes(powEnvelope.Object)
}

func BlobCreatedAtUnix(encrypted EncryptedMessage) (uint32, error) {
	if encrypted.TTL == 0 {
		return 0, fmt.Errorf("encrypted ttl must be positive")
	}
	if encrypted.ExpiresTime < encrypted.TTL {
		return 0, fmt.Errorf("encrypted expires_time is before ttl lifetime")
	}
	return encrypted.ExpiresTime - encrypted.TTL, nil
}

func parseAndValidateBlobAt(
	blobPayload []byte,
	currentConfig ConfigRuntime,
	currentTime uint32,
	verify func(modulus [PowModulusSize]byte, input []byte, difficulty uint64, y [PowProofComponentSize]byte, pi [PowProofComponentSize]byte) (bool, error),
) (SyncBlobID, EncryptedMessage, error) {
	if currentConfig.PowScaleDivisor == 0 {
		return SyncBlobID{}, EncryptedMessage{}, errPowScaleDivisorZero
	}
	if err := validateConfigPowModulus(currentConfig.PowModulus); err != nil {
		return SyncBlobID{}, EncryptedMessage{}, err
	}

	powEnvelope, err := (PowEnvelope{}).FromBytes(blobPayload)
	if err != nil {
		return SyncBlobID{}, EncryptedMessage{}, err
	}
	powEnvelopeCanonical, err := powEnvelope.MarshalCBOR()
	if err != nil {
		return SyncBlobID{}, EncryptedMessage{}, err
	}
	if !bytes.Equal(powEnvelopeCanonical, blobPayload) {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("pow envelope must use canonical cbor encoding")
	}
	if powEnvelope.Version != PowEnvelopeVersionV1 {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("unsupported pow envelope version: %d", powEnvelope.Version)
	}
	if powEnvelope.Algorithm != PowAlgorithmVDFRSA {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("unsupported pow algorithm: %d", powEnvelope.Algorithm)
	}

	if len(powEnvelope.Object) == 0 {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("pow envelope object must not be empty")
	}

	encrypted, err := (EncryptedMessage{}).FromBytes(powEnvelope.Object)
	if err != nil {
		return SyncBlobID{}, EncryptedMessage{}, err
	}
	encryptedCanonical, err := encrypted.MarshalCBOR()
	if err != nil {
		return SyncBlobID{}, EncryptedMessage{}, err
	}
	if !bytes.Equal(encryptedCanonical, powEnvelope.Object) {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("encrypted message object must use canonical cbor encoding")
	}
	if encrypted.Version != EncryptedMessageVersionV1 {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("unsupported encrypted message version: %d", encrypted.Version)
	}
	if len(encrypted.Payload) == 0 {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("encrypted payload must not be empty")
	}
	if encrypted.TTL == 0 {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("encrypted ttl must be positive")
	}
	if encrypted.ExpiresTime < currentTime {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("encrypted messages is expired")
	}
	maxExpiresAt := uint64(currentTime) + uint64(encrypted.TTL) + 2
	if uint64(encrypted.ExpiresTime) > maxExpiresAt {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("expires_time exceeds ttl-bound lifetime")
	}

	expectedDifficulty := pow.CalculateDifficulty(
		currentConfig.PowBaseTarget,
		currentConfig.PowScaleDivisor,
		time.Duration(encrypted.TTL)*time.Second,
		len(powEnvelope.Object),
	)
	powInputHash, err := encrypted.PowInputHash()
	if err != nil {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("build pow input hash: %w", err)
	}
	valid, err := verify(currentConfig.PowModulus, powInputHash[:], expectedDifficulty, powEnvelope.Y, powEnvelope.Pi)
	if err != nil {
		return SyncBlobID{}, EncryptedMessage{}, err
	}
	if !valid {
		return SyncBlobID{}, EncryptedMessage{}, fmt.Errorf("vdf proof does not satisfy difficulty %d", expectedDifficulty)
	}

	return DeriveSyncBlobID(encrypted.StreamNumber, blobPayload), encrypted, nil
}

func nowUnixSeconds() uint32 {
	seconds := time.Now().UTC().Unix()
	if seconds < 0 || seconds > int64(math.MaxUint32) {
		panic(fmt.Sprintf("unix timestamp out of uint32 range: %d", seconds))
	}
	return uint32(seconds)
}
