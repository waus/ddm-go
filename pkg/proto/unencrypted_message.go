package proto

import (
	"fmt"
)

type unencryptedEnvelopeCBOR struct {
	_          struct{} `cbor:",toarray"`
	Magic      uint32
	Version    uint8
	SignedBody []byte
}

type messageBodyCBOR struct {
	_           struct{} `cbor:",toarray"`
	MessageID   [16]byte
	Sender      Address
	MessageType uint8
	Message     []byte
	AckData     []byte
}

// UnencryptedMessageData is the decrypted message payload schema.
type UnencryptedMessageData struct {
	Magic       uint32 // Must equal UnencryptedMessageMagic constant.
	Version     uint8
	MessageID   [16]byte // UUID v4 encoded as 16 bytes; stable across retries of the same logical message.
	Sender      Address
	MessageType MessageType
	Message     []byte // User payload
	SignedBody  []byte // COSE_Sign1 over the canonical CBOR-encoded message body.
	AckData     []byte // Serialized PowEnvelope carrying a precomputed ACK sync blob. Empty for MessageTypeAck.
}

func (v UnencryptedMessageData) Validate() error {
	if v.Magic != UnencryptedMessageMagic {
		return fmt.Errorf("unsupported unencrypted message magic: 0x%08x", v.Magic)
	}
	if v.Version != UnencryptedMessageVersionV1 {
		return fmt.Errorf("unsupported unencrypted message version: %d", v.Version)
	}
	switch v.MessageType {
	case MessageTypePlain, MessageTypeMarkdown, MessageTypeBinary, MessageTypeAck:
	default:
		return fmt.Errorf("unsupported unencrypted message type: %d", v.MessageType)
	}
	if v.MessageType == MessageTypeAck {
		if len(v.Message) != 16 {
			return fmt.Errorf("ack message payload must be 16 bytes, got %d", len(v.Message))
		}
		if len(v.AckData) != 0 {
			return fmt.Errorf("ack data must be empty for ack messages")
		}
	}
	if len(v.SignedBody) == 0 {
		return fmt.Errorf("message signature must not be empty")
	}
	if err := v.VerifySignature(); err != nil {
		return fmt.Errorf("verify unencrypted message signature: %w", err)
	}
	return nil
}

func (v UnencryptedMessageData) marshalSignedBody() ([]byte, error) {
	return marshalDeterministicCBOR(messageBodyCBOR{
		MessageID:   v.MessageID,
		Sender:      v.Sender,
		MessageType: uint8(v.MessageType),
		Message:     append([]byte(nil), v.Message...),
		AckData:     append([]byte(nil), v.AckData...),
	})
}

func (v *UnencryptedMessageData) unmarshalSignedBody(payload []byte) error {
	var body messageBodyCBOR
	if err := unmarshalDeterministicCBOR(payload, &body); err != nil {
		return err
	}
	v.MessageID = body.MessageID
	v.Sender = body.Sender
	v.MessageType = MessageType(body.MessageType)
	v.Message = append([]byte(nil), body.Message...)
	v.AckData = append([]byte(nil), body.AckData...)
	return nil
}

func (v *UnencryptedMessageData) Sign(privateKey []byte) error {
	payload, err := v.marshalSignedBody()
	if err != nil {
		return err
	}
	signed, err := signCOSE(payload, privateKey)
	if err != nil {
		return err
	}
	v.SignedBody = signed
	return nil
}

func (v UnencryptedMessageData) VerifySignature() error {
	payload, err := verifyCOSE(v.SignedBody, v.Sender.Pubkey[:])
	if err != nil {
		return err
	}
	expected, err := v.marshalSignedBody()
	if err != nil {
		return err
	}
	return ensureSignedPayloadMatches(expected, payload)
}

func (v UnencryptedMessageData) MarshalCBOR() ([]byte, error) {
	if err := v.Validate(); err != nil {
		return nil, err
	}
	return marshalDeterministicCBOR(unencryptedEnvelopeCBOR{
		Magic:      v.Magic,
		Version:    v.Version,
		SignedBody: append([]byte(nil), v.SignedBody...),
	})
}

func (v UnencryptedMessageData) FromBytes(data []byte) (UnencryptedMessageData, error) {
	if err := ensureMaxSize(data, maxSignedMessageBytes, "unencrypted message envelope"); err != nil {
		return UnencryptedMessageData{}, err
	}

	var envelope unencryptedEnvelopeCBOR
	if err := unmarshalDeterministicCBOR(data, &envelope); err != nil {
		return UnencryptedMessageData{}, err
	}
	if err := ensureMaxSize(envelope.SignedBody, maxSignedMessageBytes, "unencrypted message signature"); err != nil {
		return UnencryptedMessageData{}, err
	}

	out := UnencryptedMessageData{
		Magic:      envelope.Magic,
		Version:    envelope.Version,
		SignedBody: append([]byte(nil), envelope.SignedBody...),
	}
	signedPayload, err := decodeCOSEPayload(out.SignedBody)
	if err != nil {
		return UnencryptedMessageData{}, err
	}
	if err := out.unmarshalSignedBody(signedPayload); err != nil {
		return UnencryptedMessageData{}, err
	}
	return out, nil
}

// ValidateUnencryptedMessageData validates a message after unmarshalling.
func ValidateUnencryptedMessageData(value UnencryptedMessageData) error {
	return value.Validate()
}
