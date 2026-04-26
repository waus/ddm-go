package proto

import (
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
	"strings"
)

type StreamID uint32

func (s StreamID) Uint32() uint32 {
	return uint32(s)
}

func (s StreamID) Hex() string {
	return fmt.Sprintf("%08x", s)
}

type Address struct {
	_       struct{} `cbor:",toarray"`
	Version uint8
	Policy  uint8
	Pubkey  [32]byte
}

type addressWire Address

func NewAddressV1(publicKey []byte, policy uint8) (Address, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return Address{}, fmt.Errorf("public key must be %d bytes, got %d", ed25519.PublicKeySize, len(publicKey))
	}
	if policy&^addressPolicyKnownMask != 0 {
		return Address{}, fmt.Errorf("unsupported address policy bits: 0x%02x", policy&^addressPolicyKnownMask)
	}
	var addr Address
	addr.Version = AddressVersionV1
	addr.Policy = policy
	copy(addr.Pubkey[:], publicKey)
	return addr, nil
}

func ParseAddress(raw string) (Address, error) {
	value := strings.TrimSpace(raw)
	bin, err := addressEncoding.DecodeString(strings.ToUpper(value))
	if err != nil {
		return Address{}, ErrBadAddress
	}
	return parseAddressDisplay(bin)
}

func ParseAddressSerialized(serialized []byte) (Address, error) {
	var decoded addressWire
	if err := unmarshalDeterministicCBOR(serialized, &decoded); err != nil {
		return Address{}, ErrBadAddress
	}
	parsed := Address(decoded)
	if err := parsed.validate(); err != nil {
		return Address{}, ErrBadAddress
	}
	return parsed, nil
}

func (a Address) MarshalCBOR() ([]byte, error) {
	if err := a.validate(); err != nil {
		return nil, err
	}
	return marshalDeterministicCBOR(addressWire(a))
}

func (a *Address) UnmarshalCBOR(data []byte) error {
	parsed, err := ParseAddressSerialized(data)
	if err != nil {
		return err
	}
	*a = parsed
	return nil
}

func (a Address) Serialize() []byte {
	out, err := a.MarshalCBOR()
	if err != nil {
		panic(fmt.Sprintf("serialize address: %v", err))
	}
	return out
}

func (a Address) String() string {
	return strings.ToLower(addressEncoding.EncodeToString(a.displayBytes()))
}

func (a Address) RequiresACK() bool {
	return a.Policy&AddressPolicyAckExpected != 0
}

func (a Address) StreamID() StreamID {
	serialized := a.Serialize()
	sum := sha256.Sum256(serialized)
	return StreamID(uint32(sum[0])<<24 | uint32(sum[1])<<16 | uint32(sum[2])<<8 | uint32(sum[3]))
}

func (a Address) validate() error {
	if a.Version != AddressVersionV1 {
		return fmt.Errorf("unsupported address version: %d", a.Version)
	}
	if a.Policy&^addressPolicyKnownMask != 0 {
		return fmt.Errorf("unsupported address policy bits: 0x%02x", a.Policy&^addressPolicyKnownMask)
	}
	return nil
}

func (a Address) displayBytes() []byte {
	if err := a.validate(); err != nil {
		panic(fmt.Sprintf("serialize address display: %v", err))
	}
	out := make([]byte, addressDisplaySize)
	out[0] = a.Version
	out[1] = a.Policy
	copy(out[2:addressDisplayPayloadSize], a.Pubkey[:])
	out[addressDisplayPayloadSize] = checksum8(out[:addressDisplayPayloadSize])
	return out
}

func parseAddressDisplay(display []byte) (Address, error) {
	if len(display) != addressDisplaySize {
		return Address{}, ErrBadAddress
	}
	if checksum8(display[:addressDisplayPayloadSize]) != display[addressDisplayPayloadSize] {
		return Address{}, ErrBadAddress
	}
	parsed := Address{
		Version: display[0],
		Policy:  display[1],
	}
	copy(parsed.Pubkey[:], display[2:addressDisplayPayloadSize])
	if err := parsed.validate(); err != nil {
		return Address{}, ErrBadAddress
	}
	return parsed, nil
}

func checksum8(data []byte) byte {
	s := byte(len(data))
	for _, b := range data {
		s = (s << 1) | (s >> 7)
		s += b
	}
	return s
}
