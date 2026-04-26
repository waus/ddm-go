package proto

import (
	"bytes"
	"strings"
	"testing"
)

func TestPowEnvelopeMarshalCBORRoundTrip(t *testing.T) {
	t.Parallel()

	original := PowEnvelope{
		Version:   1,
		Algorithm: PowAlgorithmVDFRSA,
		Y:         [PowProofComponentSize]byte{1, 2, 3},
		Pi:        [PowProofComponentSize]byte{4, 5, 6},
		Object:    []byte{0xaa, 0xbb, 0xcc},
	}

	encoded, err := original.MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal cbor: %v", err)
	}

	decoded, err := (PowEnvelope{}).FromBytes(encoded)
	if err != nil {
		t.Fatalf("decode cbor: %v", err)
	}
	if decoded.Version != original.Version {
		t.Fatalf("version = %d, want %d", decoded.Version, original.Version)
	}
	if decoded.Algorithm != original.Algorithm {
		t.Fatalf("algorithm = %d, want %d", decoded.Algorithm, original.Algorithm)
	}
	if decoded.Y != original.Y {
		t.Fatalf("Y mismatch")
	}
	if decoded.Pi != original.Pi {
		t.Fatalf("Pi mismatch")
	}
	if !bytes.Equal(decoded.Object, original.Object) {
		t.Fatalf("object = %x, want %x", decoded.Object, original.Object)
	}
}

func TestPowEnvelopeFromBytesRejectsTrailingData(t *testing.T) {
	t.Parallel()

	encoded, err := (PowEnvelope{
		Version:   1,
		Algorithm: PowAlgorithmVDFRSA,
		Y:         [PowProofComponentSize]byte{7},
		Pi:        [PowProofComponentSize]byte{8},
		Object:    []byte{0x01},
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal cbor: %v", err)
	}

	_, err = (PowEnvelope{}).FromBytes(append(encoded, 0xff))
	if err == nil {
		t.Fatal("expected trailing bytes error")
	}
	if !strings.Contains(err.Error(), "trailing bytes") {
		t.Fatalf("unexpected error: %v", err)
	}
}
