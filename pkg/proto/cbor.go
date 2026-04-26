package proto

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"

	"github.com/fxamacker/cbor/v2"
	"github.com/veraison/go-cose"
)

func mustDeterministicCBORMode() cbor.EncMode {
	mode, err := cbor.CanonicalEncOptions().EncMode()
	if err != nil {
		panic(fmt.Sprintf("create deterministic CBOR mode: %v", err))
	}
	return mode
}

func mustCBORDecodeMode() cbor.DecMode {
	mode, err := cbor.DecOptions{
		DupMapKey:        cbor.DupMapKeyEnforcedAPF,
		IndefLength:      cbor.IndefLengthForbidden,
		MaxNestedLevels:  maxCBORNestedLevels,
		MaxArrayElements: maxCBORArrayElements,
		MaxMapPairs:      maxCBORMapPairs,
	}.DecMode()
	if err != nil {
		panic(fmt.Sprintf("create CBOR decode mode: %v", err))
	}
	return mode
}

func marshalDeterministicCBOR(value any) ([]byte, error) {
	out, err := deterministicCBOR.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("marshal deterministic cbor: %w", err)
	}
	return out, nil
}

func unmarshalDeterministicCBOR(data []byte, target any) error {
	rest, err := decodedCBOR.UnmarshalFirst(data, target)
	if err != nil {
		return fmt.Errorf("decode cbor: %w", err)
	}
	if len(rest) != 0 {
		return fmt.Errorf("unexpected %d trailing bytes", len(rest))
	}
	return nil
}

func ensureMaxSize(data []byte, max int, label string) error {
	if len(data) > max {
		return fmt.Errorf("%s exceeds limit: got %d bytes, max %d", label, len(data), max)
	}
	return nil
}

func signCOSE(payload []byte, privateKey []byte) ([]byte, error) {
	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf(
			"private key size: got %d, want %d",
			len(privateKey),
			ed25519.PrivateKeySize,
		)
	}

	signer, err := cose.NewSigner(cose.AlgorithmEdDSA, ed25519.PrivateKey(privateKey))
	if err != nil {
		return nil, fmt.Errorf("create cose signer: %w", err)
	}

	msg := cose.NewSign1Message()
	msg.Headers.Protected.SetAlgorithm(cose.AlgorithmEdDSA)
	msg.Payload = append([]byte(nil), payload...)
	if err := msg.Sign(rand.Reader, nil, signer); err != nil {
		return nil, fmt.Errorf("sign cose message: %w", err)
	}

	signed, err := msg.MarshalCBOR()
	if err != nil {
		return nil, fmt.Errorf("marshal cose sign1: %w", err)
	}
	return signed, nil
}

func verifyCOSE(signed []byte, publicKey []byte) ([]byte, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf(
			"public key size: got %d, want %d",
			len(publicKey),
			ed25519.PublicKeySize,
		)
	}

	var msg cose.Sign1Message
	if err := msg.UnmarshalCBOR(signed); err != nil {
		return nil, fmt.Errorf("decode cose sign1: %w", err)
	}

	verifier, err := cose.NewVerifier(cose.AlgorithmEdDSA, ed25519.PublicKey(publicKey))
	if err != nil {
		return nil, fmt.Errorf("create cose verifier: %w", err)
	}
	if err := msg.Verify(nil, verifier); err != nil {
		return nil, fmt.Errorf("verify cose sign1: %w", err)
	}

	return append([]byte(nil), msg.Payload...), nil
}

func decodeCOSEPayload(signed []byte) ([]byte, error) {
	var msg cose.Sign1Message
	if err := msg.UnmarshalCBOR(signed); err != nil {
		return nil, fmt.Errorf("decode cose sign1: %w", err)
	}
	return append([]byte(nil), msg.Payload...), nil
}

func ensureSignedPayloadMatches(expected []byte, actual []byte) error {
	if !bytes.Equal(actual, expected) {
		return fmt.Errorf("signed payload does not match message body")
	}
	return nil
}
