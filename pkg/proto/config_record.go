package proto

import (
	"fmt"
	"math/big"
	"time"

	"github.com/fxamacker/cbor/v2"
)

// ConfigRecord is a serialized signed config record.
type ConfigRecord []byte

type configRecordParts struct {
	Version uint8
	Payload []byte
}

type configV1CoreCBOR struct {
	_               struct{} `cbor:",toarray"`
	SeqNo           uint64
	ActiveFromUnix  int64
	PowBaseTarget   uint64
	PowScaleDivisor uint64
	PowModulus      [PowModulusSize]byte
}

// ConfigV1Core is the unsigned payload body for config record version 1.
type ConfigV1Core struct {
	SeqNo           uint64
	ActiveFrom      time.Time
	PowBaseTarget   uint64
	PowScaleDivisor uint64
	PowModulus      [PowModulusSize]byte
}

// ConfigV1Payload is the full signed payload for config record version 1.
type ConfigV1Payload struct {
	ConfigV1Core
	SignedPayload []byte
}

// NOTE: ConfigV1Payload intentionally exposes both structured core fields and signed bytes.
// Callers can construct instances directly; consistency is validated explicitly where required.

// ConfigRuntime is the currently resolved config state.
type ConfigRuntime struct {
	Version uint8
	ConfigV1Core
}

// Clone returns a deep copy of the record.
func (r ConfigRecord) Clone() ConfigRecord {
	return ConfigRecord(append([]byte(nil), r...))
}

func (r ConfigRecord) Bytes() []byte {
	return append([]byte(nil), r...)
}

func (r ConfigRecord) MarshalBinary() ([]byte, error) {
	if len(r) == 0 {
		return nil, errConfigRecordEmpty
	}
	return r.Bytes(), nil
}

func (r ConfigRecord) Version() (uint8, error) {
	decoded, err := parseConfigRecordCBOR(r)
	if err != nil {
		return 0, err
	}
	return decoded.Version, nil
}

func (r ConfigRecord) Payload() ([]byte, error) {
	decoded, err := parseConfigRecordCBOR(r)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), decoded.Payload...), nil
}

func BuildConfigRecord(version uint8, payload []byte) (ConfigRecord, error) {
	blob, err := marshalDeterministicCBOR([]any{version, cbor.RawMessage(append([]byte(nil), payload...))})
	if err != nil {
		return ConfigRecord{}, err
	}
	return ConfigRecord(blob), nil
}

func ParseConfigRecord(blob []byte) (ConfigRecord, error) {
	if _, err := parseConfigRecordCBOR(blob); err != nil {
		return ConfigRecord{}, err
	}
	return ConfigRecord(append([]byte(nil), blob...)), nil
}

func normalizeConfigV1Core(core ConfigV1Core) ConfigV1Core {
	core.ActiveFrom = core.ActiveFrom.UTC()
	return core
}

// MarshalCBOR encodes the config v1 core payload using deterministic CBOR.
func (c ConfigV1Core) MarshalCBOR() ([]byte, error) {
	normalized := normalizeConfigV1Core(c)
	if normalized.PowScaleDivisor == 0 {
		return nil, errPowScaleDivisorZero
	}
	if err := validateConfigPowModulus(normalized.PowModulus); err != nil {
		return nil, err
	}
	return marshalDeterministicCBOR(configV1CoreCBOR{
		SeqNo:           normalized.SeqNo,
		ActiveFromUnix:  normalized.ActiveFrom.Unix(),
		PowBaseTarget:   normalized.PowBaseTarget,
		PowScaleDivisor: normalized.PowScaleDivisor,
		PowModulus:      normalized.PowModulus,
	})
}

// MarshalBinary returns the encoded COSE_Sign1 payload bytes.
func (p ConfigV1Payload) MarshalBinary() ([]byte, error) {
	if len(p.SignedPayload) == 0 {
		return nil, errConfigSignatureEmpty
	}
	return append([]byte(nil), p.SignedPayload...), nil
}

// VerifySignature verifies the COSE signature using the supplied admin public key.
func (p ConfigV1Payload) VerifySignature(publicKey []byte) error {
	payload, err := verifyCOSE(p.SignedPayload, publicKey)
	if err != nil {
		return err
	}
	expected, err := p.MarshalCBOR()
	if err != nil {
		return err
	}
	return ensureSignedPayloadMatches(expected, payload)
}

// ParseConfigV1Payload decodes a COSE-signed version 1 config payload.
func ParseConfigV1Payload(payload []byte) (ConfigV1Payload, error) {
	if err := ensureMaxSize(payload, maxConfigPayloadBytes, "config payload"); err != nil {
		return ConfigV1Payload{}, err
	}
	signedPayload, err := decodeCOSEPayload(payload)
	if err != nil {
		return ConfigV1Payload{}, err
	}
	if err := ensureMaxSize(signedPayload, maxConfigPayloadBytes, "config payload body"); err != nil {
		return ConfigV1Payload{}, err
	}

	var decoded configV1CoreCBOR
	if err := unmarshalDeterministicCBOR(signedPayload, &decoded); err != nil {
		return ConfigV1Payload{}, err
	}

	out := ConfigV1Payload{
		ConfigV1Core: ConfigV1Core{
			SeqNo:           decoded.SeqNo,
			ActiveFrom:      time.Unix(decoded.ActiveFromUnix, 0).UTC(),
			PowBaseTarget:   decoded.PowBaseTarget,
			PowScaleDivisor: decoded.PowScaleDivisor,
			PowModulus:      decoded.PowModulus,
		},
		SignedPayload: append([]byte(nil), payload...),
	}
	if err := validateConfigPowModulus(out.PowModulus); err != nil {
		return ConfigV1Payload{}, err
	}
	if out.PowScaleDivisor == 0 {
		return ConfigV1Payload{}, errPowScaleDivisorZero
	}
	return out, nil
}

func parseConfigRecordCBOR(blob []byte) (configRecordParts, error) {
	if err := ensureMaxSize(blob, maxConfigPayloadBytes, "config record"); err != nil {
		return configRecordParts{}, err
	}
	var decoded []cbor.RawMessage
	if err := unmarshalDeterministicCBOR(blob, &decoded); err != nil {
		return configRecordParts{}, err
	}
	if len(decoded) != 2 {
		return configRecordParts{}, fmt.Errorf("config record must contain 2 elements, got %d", len(decoded))
	}
	var version uint8
	if err := unmarshalDeterministicCBOR(decoded[0], &version); err != nil {
		return configRecordParts{}, fmt.Errorf("decode config record version: %w", err)
	}
	payload := decoded[1]
	if len(payload) == 0 {
		return configRecordParts{}, errConfigPayloadEmpty
	}
	return configRecordParts{
		Version: version,
		Payload: append([]byte(nil), payload...),
	}, nil
}

func BuildConfigV1Payload(core ConfigV1Core, privateKey []byte) (ConfigV1Payload, error) {
	payloadBytes, err := core.MarshalCBOR()
	if err != nil {
		return ConfigV1Payload{}, err
	}
	signed, err := signCOSE(payloadBytes, privateKey)
	if err != nil {
		return ConfigV1Payload{}, err
	}
	return ConfigV1Payload{
		ConfigV1Core:  normalizeConfigV1Core(core),
		SignedPayload: signed,
	}, nil
}

type simpleError string

func (e simpleError) Error() string { return string(e) }

func validateConfigPowModulus(value [PowModulusSize]byte) error {
	modulus := new(big.Int).SetBytes(value[:])
	if modulus.Sign() == 0 {
		return simpleError("pow_modulus must not be zero")
	}
	if value[0]&0x80 == 0 {
		return simpleError("pow_modulus must be a full-length 1024-bit value")
	}
	if modulus.Cmp(big.NewInt(3)) < 0 {
		return simpleError("pow_modulus must be greater than or equal to 3")
	}
	if value[PowModulusSize-1]%2 == 0 {
		return simpleError("pow_modulus must be odd")
	}
	for _, prime := range []int64{3, 5, 7, 11, 13, 17, 19, 23, 29, 31} {
		if new(big.Int).Mod(modulus, big.NewInt(prime)).Sign() == 0 {
			return fmt.Errorf("pow_modulus must not be divisible by %d", prime)
		}
	}
	if modulus.BitLen() > PowModulusSize*8 {
		return fmt.Errorf("pow_modulus bit length must be <= %d", PowModulusSize*8)
	}
	return nil
}
