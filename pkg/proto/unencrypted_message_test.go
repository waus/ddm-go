package proto

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"

	"github.com/fxamacker/cbor/v2"
)

func TestUnencryptedMessageSignedBodyReusesAddressEncoding(t *testing.T) {
	t.Parallel()

	pub := make([]byte, 32)
	for i := range pub {
		pub[i] = byte(i + 1)
	}
	sender, err := NewAddressV1(pub, AddressPolicyAckExpected)
	if err != nil {
		t.Fatalf("new address: %v", err)
	}

	var messageID [16]byte
	for i := range messageID {
		messageID[i] = byte(i)
	}

	encoded, err := (UnencryptedMessageData{
		MessageID:   messageID,
		Sender:      sender,
		MessageType: MessageTypePlain,
		Message:     []byte("hello"),
		AckData:     []byte{0xaa, 0xbb},
	}).marshalSignedBody()
	if err != nil {
		t.Fatalf("marshal signed body: %v", err)
	}

	var body struct {
		_           struct{} `cbor:",toarray"`
		MessageID   []byte
		Sender      cbor.RawMessage
		MessageType uint8
		Message     []byte
		AckData     []byte
	}
	if err := unmarshalDeterministicCBOR(encoded, &body); err != nil {
		t.Fatalf("decode signed body: %v", err)
	}

	senderCBOR, err := sender.MarshalCBOR()
	if err != nil {
		t.Fatalf("marshal sender cbor: %v", err)
	}
	if !bytes.Equal(body.Sender, senderCBOR) {
		t.Fatalf("sender encoding mismatch: got %x want %x", body.Sender, senderCBOR)
	}

	var decoded UnencryptedMessageData
	err = decoded.unmarshalSignedBody(encoded)
	if err != nil {
		t.Fatalf("decode signed payload: %v", err)
	}
	if decoded.Sender.String() != sender.String() {
		t.Fatalf("sender roundtrip mismatch: got %q want %q", decoded.Sender.String(), sender.String())
	}
}

func TestUnencryptedMessageSignedBodyRejectsInvalidSenderAddress(t *testing.T) {
	t.Parallel()

	invalidSender, err := marshalDeterministicCBOR(struct {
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
		t.Fatalf("marshal invalid sender: %v", err)
	}

	var messageID [16]byte
	payload, err := marshalDeterministicCBOR(struct {
		_           struct{} `cbor:",toarray"`
		MessageID   [16]byte
		Sender      cbor.RawMessage
		MessageType uint8
		Message     []byte
		AckData     []byte
	}{
		MessageID:   messageID,
		Sender:      invalidSender,
		MessageType: uint8(MessageTypePlain),
		Message:     []byte("hello"),
	})
	if err != nil {
		t.Fatalf("marshal signed payload: %v", err)
	}

	var decoded UnencryptedMessageData
	if err := decoded.unmarshalSignedBody(payload); err == nil {
		t.Fatalf("expected invalid sender address error")
	}
}

func TestUnencryptedMessageFromBytesRejectsUnsupportedVersion(t *testing.T) {
	t.Parallel()

	decoded, err := (UnencryptedMessageData{}).FromBytes(mustMarshalUnencryptedEnvelope(t, 2, validSignedBodyForTest(t)))
	if err != nil {
		t.Fatalf("from bytes: %v", err)
	}
	err = ValidateUnencryptedMessageData(decoded)
	if err == nil {
		t.Fatalf("expected unsupported version error")
	}
	if !strings.Contains(err.Error(), "unsupported unencrypted message version") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestUnencryptedMessageValidatorRejectsInvalidMagic(t *testing.T) {
	t.Parallel()

	message := validUnencryptedMessageForTest(t)
	message.Magic = 0

	err := ValidateUnencryptedMessageData(message)
	if err == nil {
		t.Fatalf("expected invalid magic error")
	}
	if !strings.Contains(err.Error(), "unsupported unencrypted message magic") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestUnencryptedMessageValidatorRejectsTamperedSignature(t *testing.T) {
	t.Parallel()

	message := validUnencryptedMessageForTest(t)
	message.Message = []byte("tampered")

	err := ValidateUnencryptedMessageData(message)
	if err == nil {
		t.Fatalf("expected signature validation error")
	}
	if !strings.Contains(err.Error(), "verify unencrypted message signature") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func validUnencryptedMessageForTest(t *testing.T) UnencryptedMessageData {
	t.Helper()

	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate keypair: %v", err)
	}
	sender, err := NewAddressV1(publicKey, AddressPolicyAckExpected)
	if err != nil {
		t.Fatalf("new address: %v", err)
	}

	message := UnencryptedMessageData{
		Magic:       UnencryptedMessageMagic,
		Version:     UnencryptedMessageVersionV1,
		MessageID:   [16]byte{1, 2, 3, 4},
		Sender:      sender,
		MessageType: MessageTypePlain,
		Message:     []byte("hello"),
	}
	if err := message.Sign(privateKey); err != nil {
		t.Fatalf("sign message: %v", err)
	}
	return message
}

func validSignedBodyForTest(t *testing.T) []byte {
	t.Helper()

	message := validUnencryptedMessageForTest(t)
	return append([]byte(nil), message.SignedBody...)
}

func mustMarshalUnencryptedEnvelope(t *testing.T, version uint8, signedBody []byte) []byte {
	t.Helper()

	raw, err := marshalDeterministicCBOR(unencryptedEnvelopeCBOR{
		Magic:      UnencryptedMessageMagic,
		Version:    version,
		SignedBody: append([]byte(nil), signedBody...),
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return raw
}
