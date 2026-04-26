package proto

import "crypto/sha256"

// PowEnvelope is the top-level shared stream object.
type PowEnvelope struct {
	_         struct{} `cbor:",toarray"`
	Version   uint8
	Algorithm PowAlgorithm
	Y         [PowProofComponentSize]byte
	Pi        [PowProofComponentSize]byte
	Object    []byte // Serialized EncryptedMessage.
}

// EncryptedMessage is the proof-of-work-bound inner object.
type EncryptedMessage struct {
	_            struct{} `cbor:",toarray"`
	Version      uint8
	TTL          uint32
	ExpiresTime  uint32
	StreamNumber StreamID
	Payload      []byte // Serialized age payload.
}

type powEnvelopeWire PowEnvelope
type encryptedMessageWire EncryptedMessage

func (v PowEnvelope) MarshalCBOR() ([]byte, error) {
	return marshalDeterministicCBOR(powEnvelopeWire(v))
}

func (v PowEnvelope) FromBytes(data []byte) (PowEnvelope, error) {
	if err := ensureMaxSize(data, maxPowEnvelopeBytes, "pow envelope"); err != nil {
		return PowEnvelope{}, err
	}
	var decoded powEnvelopeWire
	if err := unmarshalDeterministicCBOR(data, &decoded); err != nil {
		return PowEnvelope{}, err
	}
	return PowEnvelope(decoded), nil
}

func (v EncryptedMessage) MarshalCBOR() ([]byte, error) {
	return marshalDeterministicCBOR(encryptedMessageWire(v))
}

func (v EncryptedMessage) FromBytes(data []byte) (EncryptedMessage, error) {
	if err := ensureMaxSize(data, maxEncryptedMessageBytes, "encrypted message"); err != nil {
		return EncryptedMessage{}, err
	}
	var decoded encryptedMessageWire
	if err := unmarshalDeterministicCBOR(data, &decoded); err != nil {
		return EncryptedMessage{}, err
	}
	return EncryptedMessage(decoded), nil
}

func (v EncryptedMessage) PowInputHash() ([sha256.Size]byte, error) {
	canonicalPayload, err := v.MarshalCBOR()
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(canonicalPayload), nil
}
