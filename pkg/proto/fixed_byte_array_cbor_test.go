package proto

import (
	"bytes"
	"testing"
)

func TestFixedByteArraysKeepLegacyCBORByteStringEncoding(t *testing.T) {
	t.Parallel()

	var pubkey [32]byte
	for i := range pubkey {
		pubkey[i] = byte(i + 1)
	}
	var messageID [16]byte
	for i := range messageID {
		messageID[i] = byte(0x10 + i)
	}

	addressEncoded, err := (Address{
		Version: AddressVersionV1,
		Policy:  AddressPolicyAckExpected,
		Pubkey:  pubkey,
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal address: %v", err)
	}
	addressLegacyEncoded, err := marshalDeterministicCBOR(struct {
		_       struct{} `cbor:",toarray"`
		Version uint8
		Policy  uint8
		Pubkey  []byte
	}{
		Version: AddressVersionV1,
		Policy:  AddressPolicyAckExpected,
		Pubkey:  append([]byte(nil), pubkey[:]...),
	})
	if err != nil {
		t.Fatalf("marshal address with slices: %v", err)
	}
	if !bytes.Equal(addressEncoded, addressLegacyEncoded) {
		t.Fatalf("address encoding changed: got %x want %x", addressEncoded, addressLegacyEncoded)
	}

	powEnvelopeEncoded, err := (PowEnvelope{
		Version:   1,
		Algorithm: PowAlgorithmVDFRSA,
		Y:         [PowProofComponentSize]byte{0xaa, 0xbb},
		Pi:        [PowProofComponentSize]byte{0xcc, 0xdd},
		Object:    []byte{0xaa, 0xbb, 0xcc},
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal pow envelope: %v", err)
	}
	legacyY := make([]byte, PowProofComponentSize)
	legacyY[0] = 0xaa
	legacyY[1] = 0xbb
	legacyPi := make([]byte, PowProofComponentSize)
	legacyPi[0] = 0xcc
	legacyPi[1] = 0xdd
	powEnvelopeLegacyEncoded, err := marshalDeterministicCBOR(struct {
		_         struct{} `cbor:",toarray"`
		Version   uint8
		Algorithm uint8
		Y         []byte
		Pi        []byte
		Object    []byte
	}{
		Version:   1,
		Algorithm: uint8(PowAlgorithmVDFRSA),
		Y:         legacyY,
		Pi:        legacyPi,
		Object:    []byte{0xaa, 0xbb, 0xcc},
	})
	if err != nil {
		t.Fatalf("marshal pow envelope with legacy shape: %v", err)
	}
	if !bytes.Equal(powEnvelopeEncoded, powEnvelopeLegacyEncoded) {
		t.Fatalf("pow envelope encoding changed: got %x want %x", powEnvelopeEncoded, powEnvelopeLegacyEncoded)
	}

	messageEncoded, err := marshalDeterministicCBOR(messageBodyCBOR{
		MessageID:   messageID,
		Sender:      Address{Version: AddressVersionV1, Policy: AddressPolicyAckExpected, Pubkey: pubkey},
		MessageType: uint8(MessageTypePlain),
		Message:     []byte("hello"),
		AckData:     []byte{0xaa, 0xbb},
	})
	if err != nil {
		t.Fatalf("marshal message body with arrays: %v", err)
	}
	messageLegacyEncoded, err := marshalDeterministicCBOR(struct {
		_           struct{} `cbor:",toarray"`
		MessageID   []byte
		Sender      Address
		MessageType uint8
		Message     []byte
		AckData     []byte
	}{
		MessageID:   append([]byte(nil), messageID[:]...),
		Sender:      Address{Version: AddressVersionV1, Policy: AddressPolicyAckExpected, Pubkey: pubkey},
		MessageType: uint8(MessageTypePlain),
		Message:     []byte("hello"),
		AckData:     []byte{0xaa, 0xbb},
	})
	if err != nil {
		t.Fatalf("marshal message body with slices: %v", err)
	}
	if !bytes.Equal(messageEncoded, messageLegacyEncoded) {
		t.Fatalf("message body encoding changed: got %x want %x", messageEncoded, messageLegacyEncoded)
	}

	encryptedEncoded, err := (EncryptedMessage{
		Version:      1,
		TTL:          1234,
		ExpiresTime:  123,
		StreamNumber: 456,
		Payload:      []byte{0xde, 0xad, 0xbe, 0xef},
	}).MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal encrypted message: %v", err)
	}
	encryptedLegacyEncoded, err := marshalDeterministicCBOR(struct {
		_            struct{} `cbor:",toarray"`
		Version      uint8
		TTL          uint32
		ExpiresTime  uint32
		StreamNumber uint32
		Payload      []byte
	}{
		Version:      1,
		TTL:          1234,
		ExpiresTime:  123,
		StreamNumber: 456,
		Payload:      []byte{0xde, 0xad, 0xbe, 0xef},
	})
	if err != nil {
		t.Fatalf("marshal encrypted message with slices: %v", err)
	}
	if !bytes.Equal(encryptedEncoded, encryptedLegacyEncoded) {
		t.Fatalf("encrypted message encoding changed: got %x want %x", encryptedEncoded, encryptedLegacyEncoded)
	}
}
