package pow

import (
	"encoding/hex"
	"fmt"
	"testing"
)

func TestSolveAndVerifyVDFProof(t *testing.T) {
	t.Parallel()

	modulus := testPowModulus()
	payload := []byte("pow-payload")
	result, err := SolveWithOptions(modulus, 12, payload, SolveOptions{})
	if err != nil {
		t.Fatalf("solve vdf: %v", err)
	}
	ok, err := Verify(modulus, payload, 12, result.Y, result.Pi)
	if err != nil {
		t.Fatalf("verify vdf: %v", err)
	}
	if !ok {
		t.Fatal("expected proof verification success")
	}
}

func TestVerifyRejectsTamperedProof(t *testing.T) {
	t.Parallel()

	modulus := testPowModulus()
	payload := []byte("pow-payload")
	result, err := SolveWithOptions(modulus, 10, payload, SolveOptions{})
	if err != nil {
		t.Fatalf("solve vdf: %v", err)
	}
	result.Pi[ProofComponentSize-1] ^= 0x01
	ok, err := Verify(modulus, payload, 10, result.Y, result.Pi)
	if err != nil {
		t.Fatalf("verify tampered proof: %v", err)
	}
	if ok {
		t.Fatal("expected tampered proof verification failure")
	}
}

func TestNormalizeProofComponentRejectsOversizedValue(t *testing.T) {
	t.Parallel()

	_, err := normalizeProofComponent(make([]byte, ProofComponentSize+1))
	if err == nil {
		t.Fatal("expected oversized proof value error")
	}
}

func testPowModulus() [ProofComponentSize]byte {
	raw, err := hex.DecodeString(
		"dff91e2d2fe04b05c94cd448db087c86c1e8a3aa27147cc6a6a29bfb3dad8d85b24e4a4cc2a1a06531603f15f5a41d52b63a53a6d60d647faeb169a12e78d900f22c14bb32e18ab9d99d37403c1860d5b84c6fc0b53b462b9ef193762a84efe6872f72348e210e0584d521a26ee9f983473e2feefe1ff5470abf0f13ea3e8bbd",
	)
	if err != nil {
		panic(fmt.Sprintf("decode test modulus: %v", err))
	}
	if len(raw) != ProofComponentSize {
		panic(fmt.Sprintf("invalid test modulus length: %d", len(raw)))
	}
	var modulus [ProofComponentSize]byte
	copy(modulus[:], raw)
	return modulus
}
