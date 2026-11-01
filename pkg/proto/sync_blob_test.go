package proto

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/waus/ddm-go/pkg/pow"
)

var testPowModulus = mustDecodePowModulusHex(
	"dff91e2d2fe04b05c94cd448db087c86c1e8a3aa27147cc6a6a29bfb3dad8d85b24e4a4cc2a1a06531603f15f5a41d52b63a53a6d60d647faeb169a12e78d900f22c14bb32e18ab9d99d37403c1860d5b84c6fc0b53b462b9ef193762a84efe6872f72348e210e0584d521a26ee9f983473e2feefe1ff5470abf0f13ea3e8bbd",
)

func parseAndValidateBlob(
	blobPayload []byte,
	currentConfig ConfigRuntime,
	verify func(modulus [PowModulusSize]byte, input []byte, difficulty uint64, y [PowProofComponentSize]byte, pi [PowProofComponentSize]byte) (bool, error),
) (SyncBlobID, EncryptedMessage, error) {
	return parseAndValidateBlobAt(blobPayload, currentConfig, uint32(time.Now().UTC().Unix()), verify)
}

func parseAndValidateBlobAtTime(
	blobPayload []byte,
	currentConfig ConfigRuntime,
	currentTime time.Time,
	verify func(modulus [PowModulusSize]byte, input []byte, difficulty uint64, y [PowProofComponentSize]byte, pi [PowProofComponentSize]byte) (bool, error),
) (SyncBlobID, EncryptedMessage, error) {
	return parseAndValidateBlobAt(blobPayload, currentConfig, uint32(currentTime.UTC().Unix()), verify)
}

func TestParseAndValidateBlobReturnsDerivedIDAndEncryptedMessage(t *testing.T) {
	t.Parallel()

	cfg := ConfigRuntime{
		Version: ConfigRecordVersionV1,
		ConfigV1Core: ConfigV1Core{
			PowBaseTarget:   1000,
			PowScaleDivisor: 7_373,
			PowModulus:      testPowModulus,
		},
	}

	now := time.Now().UTC()
	encryptedPayload, err := (EncryptedMessage{
		Version:      EncryptedMessageVersionV1,
		TTL:          uint32((2 * time.Hour) / time.Second),
		ExpiresTime:  uint32(now.Add(2 * time.Hour).Unix()),
		StreamNumber: 0x01020304,
		Payload:      []byte("ciphertext"),
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal encrypted payload: %v", err)
	}

	blobPayload, err := (PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object:    encryptedPayload,
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal pow envelope: %v", err)
	}

	expectedDifficulty := pow.CalculateDifficulty(
		cfg.PowBaseTarget,
		cfg.PowScaleDivisor,
		2*time.Hour,
		len(encryptedPayload),
	)

	blobID, encrypted, err := parseAndValidateBlob(blobPayload, cfg, func(modulus [PowModulusSize]byte, input []byte, difficulty uint64, y [PowProofComponentSize]byte, pi [PowProofComponentSize]byte) (bool, error) {
		if modulus != cfg.PowModulus {
			t.Fatal("verify modulus mismatch")
		}
		expectedInputHash := sha256.Sum256(encryptedPayload)
		if string(input) != string(expectedInputHash[:]) {
			t.Fatal("verify input mismatch")
		}
		if difficulty != expectedDifficulty {
			t.Fatalf("difficulty = %d, want %d", difficulty, expectedDifficulty)
		}
		_ = y
		_ = pi
		return true, nil
	})
	if err != nil {
		t.Fatalf("parse and validate blob: %v", err)
	}

	if blobID != DeriveSyncBlobID(encrypted.StreamNumber, blobPayload) {
		t.Fatalf("derived blob id mismatch")
	}
	if encrypted.StreamNumber != 0x01020304 {
		t.Fatalf("stream number = %s, want %s", encrypted.StreamNumber.Hex(), StreamID(0x01020304).Hex())
	}
}

func TestParseAndValidateBlobRejectsUnsupportedPowEnvelopeVersion(t *testing.T) {
	t.Parallel()

	blobPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   2,
		Algorithm: PowAlgorithmVDFRSA,
		Object: mustMarshalEncryptedForTest(t, EncryptedMessage{
			Version:      EncryptedMessageVersionV1,
			TTL:          3600,
			ExpiresTime:  uint32(time.Now().Add(time.Hour).Unix()),
			StreamNumber: 1,
			Payload:      []byte("ciphertext"),
		}),
	})

	_, _, err := parseAndValidateBlob(blobPayload, testBlobConfig(), func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		t.Fatal("verify must not be called")
		return false, nil
	})
	if err == nil || !strings.Contains(err.Error(), "unsupported pow envelope version") {
		t.Fatalf("expected unsupported pow envelope version error, got %v", err)
	}
}

func TestParseAndValidateBlobRejectsNonCanonicalPowEnvelopeEncoding(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	encryptedPayload := mustMarshalEncryptedForTest(t, EncryptedMessage{
		Version:      EncryptedMessageVersionV1,
		TTL:          uint32((2 * time.Hour) / time.Second),
		ExpiresTime:  uint32(now.Add(2 * time.Hour).Unix()),
		StreamNumber: 1,
		Payload:      []byte("ciphertext"),
	})
	canonicalPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object:    encryptedPayload,
	})
	nonCanonical := encodeValueOneAsNonCanonicalSmallInt(t, canonicalPayload)

	_, _, err := parseAndValidateBlob(nonCanonical, testBlobConfig(), func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		t.Fatal("verify must not be called")
		return false, nil
	})
	if err == nil || !strings.Contains(err.Error(), "pow envelope must use canonical cbor encoding") {
		t.Fatalf("expected non-canonical pow envelope error, got %v", err)
	}
}

func TestParseAndValidateBlobRejectsUnsupportedEncryptedVersion(t *testing.T) {
	t.Parallel()

	blobPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object: mustMarshalEncryptedForTest(t, EncryptedMessage{
			Version:      3,
			TTL:          3600,
			ExpiresTime:  uint32(time.Now().Add(time.Hour).Unix()),
			StreamNumber: 1,
			Payload:      []byte("ciphertext"),
		}),
	})

	_, _, err := parseAndValidateBlob(blobPayload, testBlobConfig(), func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		t.Fatal("verify must not be called")
		return false, nil
	})
	if err == nil || !strings.Contains(err.Error(), "unsupported encrypted message version") {
		t.Fatalf("expected unsupported encrypted message version error, got %v", err)
	}
}

func TestParseAndValidateBlobRejectsNonCanonicalEncryptedMessageEncoding(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	canonicalEncrypted := mustMarshalEncryptedForTest(t, EncryptedMessage{
		Version:      EncryptedMessageVersionV1,
		TTL:          uint32((2 * time.Hour) / time.Second),
		ExpiresTime:  uint32(now.Add(2 * time.Hour).Unix()),
		StreamNumber: 1,
		Payload:      []byte("ciphertext"),
	})
	nonCanonicalEncrypted := encodeValueOneAsNonCanonicalSmallInt(t, canonicalEncrypted)
	blobPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object:    nonCanonicalEncrypted,
	})

	_, _, err := parseAndValidateBlob(blobPayload, testBlobConfig(), func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		t.Fatal("verify must not be called")
		return false, nil
	})
	if err == nil || !strings.Contains(err.Error(), "encrypted message object must use canonical cbor encoding") {
		t.Fatalf("expected non-canonical encrypted object error, got %v", err)
	}
}

func TestParseAndValidateBlobRejectsInvalidVDFProof(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	blobPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object: mustMarshalEncryptedForTest(t, EncryptedMessage{
			Version:      EncryptedMessageVersionV1,
			TTL:          uint32((90 * time.Minute) / time.Second),
			ExpiresTime:  uint32(now.Add(90 * time.Minute).Unix()),
			StreamNumber: 1,
			Payload:      []byte("ciphertext"),
		}),
	})

	_, _, err := parseAndValidateBlob(blobPayload, testBlobConfig(), func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		return false, nil
	})
	if err == nil || !strings.Contains(err.Error(), "vdf proof does not satisfy difficulty") {
		t.Fatalf("expected invalid vdf proof error, got %v", err)
	}
}

func TestParseAndValidateBlobRejectsExpiresTimeBeyondTTLLifetime(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	blobPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object: mustMarshalEncryptedForTest(t, EncryptedMessage{
			Version:      EncryptedMessageVersionV1,
			TTL:          uint32(time.Hour / time.Second),
			ExpiresTime:  uint32(now.Add(3 * time.Hour).Unix()),
			StreamNumber: 1,
			Payload:      []byte("ciphertext"),
		}),
	})

	_, _, err := parseAndValidateBlobAtTime(blobPayload, testBlobConfig(), now, func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		t.Fatal("verify must not be called")
		return false, nil
	})
	if err == nil || !strings.Contains(err.Error(), "expires_time exceeds ttl-bound lifetime") {
		t.Fatalf("expected ttl/expires mismatch error, got %v", err)
	}
}

func TestParseAndValidateBlobAllowsExpiresTimeAtTTLLifetime(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.May, 2, 10, 0, 0, 0, time.UTC)
	blobPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object: mustMarshalEncryptedForTest(t, EncryptedMessage{
			Version:      EncryptedMessageVersionV1,
			TTL:          uint32(time.Hour / time.Second),
			ExpiresTime:  uint32(now.Add(time.Hour).Unix()),
			StreamNumber: 1,
			Payload:      []byte("ciphertext"),
		}),
	})

	_, _, err := parseAndValidateBlobAtTime(blobPayload, testBlobConfig(), now, func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		return true, nil
	})
	if err != nil {
		t.Fatalf("parse and validate blob: %v", err)
	}
}

func TestParseAndValidateBlobRejectsExpiresTimeOneSecondBeyondTTLLifetime(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.May, 2, 10, 0, 0, 0, time.UTC)
	blobPayload := mustMarshalBlobForTest(t, PowEnvelope{
		Version:   PowEnvelopeVersionV1,
		Algorithm: PowAlgorithmVDFRSA,
		Object: mustMarshalEncryptedForTest(t, EncryptedMessage{
			Version:      EncryptedMessageVersionV1,
			TTL:          uint32(time.Hour / time.Second),
			ExpiresTime:  uint32(now.Add(time.Hour).Add(time.Second).Unix()),
			StreamNumber: 1,
			Payload:      []byte("ciphertext"),
		}),
	})

	_, _, err := parseAndValidateBlobAtTime(blobPayload, testBlobConfig(), now, func(_ [PowModulusSize]byte, _ []byte, _ uint64, _ [PowProofComponentSize]byte, _ [PowProofComponentSize]byte) (bool, error) {
		t.Fatal("verify must not be called")
		return false, nil
	})
	if err == nil || !strings.Contains(err.Error(), "expires_time exceeds ttl-bound lifetime") {
		t.Fatalf("expected ttl/expires mismatch error, got %v", err)
	}
}

func TestParseAndValidateBlobRejectsOversizedEnvelope(t *testing.T) {
	t.Parallel()

	_, _, err := ParseAndValidateBlob(make([]byte, maxPowEnvelopeBytes+1), testBlobConfig())
	if err == nil || !strings.Contains(err.Error(), "pow envelope exceeds limit") {
		t.Fatalf("expected pow envelope size error, got %v", err)
	}
}

func mustMarshalEncryptedForTest(t *testing.T, encrypted EncryptedMessage) []byte {
	t.Helper()

	payload, err := encrypted.MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal encrypted message: %v", err)
	}
	return payload
}

func mustMarshalBlobForTest(t *testing.T, blob PowEnvelope) []byte {
	t.Helper()

	payload, err := blob.MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal pow envelope: %v", err)
	}
	return payload
}

func testBlobConfig() ConfigRuntime {
	return ConfigRuntime{
		Version: ConfigRecordVersionV1,
		ConfigV1Core: ConfigV1Core{
			PowBaseTarget:   1000,
			PowScaleDivisor: 7_373,
			PowModulus:      testPowModulus,
		},
	}
}

func mustDecodePowModulusHex(value string) [PowModulusSize]byte {
	raw, err := hex.DecodeString(value)
	if err != nil {
		panic(fmt.Sprintf("decode test pow modulus hex: %v", err))
	}
	if len(raw) != PowModulusSize {
		panic(fmt.Sprintf("invalid test pow modulus length: %d", len(raw)))
	}
	var out [PowModulusSize]byte
	copy(out[:], raw)
	return out
}

func encodeValueOneAsNonCanonicalSmallInt(t *testing.T, payload []byte) []byte {
	t.Helper()
	if len(payload) < 3 {
		t.Fatal("payload too short for non-canonical mutation")
	}
	if payload[1] != 0x01 {
		t.Fatalf("unexpected payload[1]=0x%02x, want 0x01", payload[1])
	}
	mutated := make([]byte, 0, len(payload)+1)
	mutated = append(mutated, payload[0])
	mutated = append(mutated, 0x18, 0x01)
	mutated = append(mutated, payload[2:]...)
	return mutated
}
