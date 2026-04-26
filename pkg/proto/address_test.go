package proto

import (
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"testing"
)

func TestAddressSerializeOrder(t *testing.T) {
	t.Parallel()

	var pub [32]byte
	for i := range pub {
		pub[i] = byte(i + 1)
	}
	addr := Address{
		Version: AddressVersionV1,
		Policy:  AddressPolicyAckExpected,
		Pubkey:  pub,
	}

	serialized := addr.Serialize()
	parsed, err := ParseAddressSerialized(serialized)
	if err != nil {
		t.Fatalf("parse serialized address: %v", err)
	}
	if parsed.Version != AddressVersionV1 {
		t.Fatalf("unexpected version: %d", parsed.Version)
	}
	if parsed.Policy != AddressPolicyAckExpected {
		t.Fatalf("unexpected policy: %d", parsed.Policy)
	}
	for i := range pub {
		if parsed.Pubkey[i] != pub[i] {
			t.Fatalf("unexpected pubkey byte at %d: got=%d want=%d", i, parsed.Pubkey[i], pub[i])
		}
	}
}

func TestAddressStringRoundTrip(t *testing.T) {
	t.Parallel()

	pub := make([]byte, 32)
	for i := range pub {
		pub[i] = byte(255 - i)
	}
	addr, err := NewAddressV1(pub, AddressPolicyAckExpected)
	if err != nil {
		t.Fatalf("new address: %v", err)
	}

	encoded := strings.ToUpper(addr.String())
	parsed, err := ParseAddress(encoded)
	if err != nil {
		t.Fatalf("parse address: %v", err)
	}
	if parsed.String() != addr.String() {
		t.Fatalf("roundtrip mismatch: got=%q want=%q", parsed.String(), addr.String())
	}
	if strings.HasPrefix(parsed.String(), "ddm1") {
		t.Fatalf("address must not include legacy prefix: %q", parsed.String())
	}
	if !parsed.RequiresACK() {
		t.Fatalf("expected ack policy to be set")
	}
}

func TestAddressDisplayBytesIncludeChecksum(t *testing.T) {
	t.Parallel()

	pub := make([]byte, 32)
	for i := range pub {
		pub[i] = byte(i + 1)
	}
	addr, err := NewAddressV1(pub, AddressPolicyAckExpected)
	if err != nil {
		t.Fatalf("new address: %v", err)
	}

	display := addr.displayBytes()
	if len(display) != addressDisplaySize {
		t.Fatalf("unexpected display length: got=%d want=%d", len(display), addressDisplaySize)
	}
	if display[0] != AddressVersionV1 {
		t.Fatalf("unexpected display version: got=%d want=%d", display[0], AddressVersionV1)
	}
	if display[1] != AddressPolicyAckExpected {
		t.Fatalf("unexpected display policy: got=%d want=%d", display[1], AddressPolicyAckExpected)
	}
	if display[addressDisplayPayloadSize] != checksum8(display[:addressDisplayPayloadSize]) {
		t.Fatalf("unexpected checksum byte")
	}
}

func TestAddressStreamIDUsesSerializedBytes(t *testing.T) {
	t.Parallel()

	pub := make([]byte, 32)
	for i := range pub {
		pub[i] = byte(i*3 + 1)
	}
	addr, err := NewAddressV1(pub, 0)
	if err != nil {
		t.Fatalf("new address: %v", err)
	}

	serialized := addr.Serialize()
	sum := sha256.Sum256(serialized)
	want := binary.BigEndian.Uint32(sum[:4])
	if addr.StreamID().Uint32() != want {
		t.Fatalf("unexpected stream id: got=%08x want=%08x", addr.StreamID().Uint32(), want)
	}
}

func TestParseAddressSerializedRejectsUnknownPolicyBits(t *testing.T) {
	t.Parallel()

	raw, err := marshalDeterministicCBOR(struct {
		_       struct{} `cbor:",toarray"`
		Version uint8
		Policy  uint8
		Pubkey  [32]byte
	}{
		Version: AddressVersionV1,
		Policy:  0x02,
		Pubkey:  [32]byte{},
	})
	if err != nil {
		t.Fatalf("marshal raw address: %v", err)
	}
	if _, err := ParseAddressSerialized(raw); err == nil {
		t.Fatalf("expected unknown policy bits error")
	}
}

func TestParseAddressRejectsBadChecksum(t *testing.T) {
	t.Parallel()

	addr, err := NewAddressV1(make([]byte, 32), 0)
	if err != nil {
		t.Fatalf("new address: %v", err)
	}
	raw := addr.displayBytes()
	raw[addressDisplayPayloadSize] ^= 0xff
	encoded := strings.ToLower(addressEncoding.EncodeToString(raw))
	if _, err := ParseAddress(encoded); err == nil {
		t.Fatalf("expected checksum error")
	}
}

func TestAddressMarshalCBORRejectsUnknownPolicyBits(t *testing.T) {
	t.Parallel()

	_, err := (Address{
		Version: AddressVersionV1,
		Policy:  0x02,
	}).MarshalCBOR()
	if err == nil {
		t.Fatalf("expected unknown policy bits error")
	}
}
