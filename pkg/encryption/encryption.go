package encryption

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"

	"filippo.io/age"
	"filippo.io/age/agessh"
	"golang.org/x/crypto/ssh"
)

func NewAccountKeys() (publicKey []byte, privateKey []byte, err error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate ed25519 key: %w", err)
	}
	return append([]byte(nil), pub...), append([]byte(nil), priv...), nil
}

func EncryptForRecipient(recipientPublicKey []byte, plaintext []byte) (ciphertext []byte, err error) {
	recipient, err := recipientFromPublicKey(recipientPublicKey)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	writer, err := age.Encrypt(&out, recipient)
	if err != nil {
		return nil, fmt.Errorf("age encrypt: %w", err)
	}
	if _, err := writer.Write(plaintext); err != nil {
		return nil, fmt.Errorf("write plaintext: %w", err)
	}
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("finalize age payload: %w", err)
	}
	return out.Bytes(), nil
}

func DecryptWithPrivateKey(privateKey []byte, ciphertext []byte) ([]byte, error) {
	identity, err := identityFromPrivateKey(privateKey)
	if err != nil {
		return nil, err
	}
	reader, err := age.Decrypt(bytes.NewReader(ciphertext), identity)
	if err != nil {
		return nil, fmt.Errorf("age decrypt: %w", err)
	}
	plaintext, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read decrypted payload: %w", err)
	}
	return plaintext, nil
}

func recipientFromPublicKey(publicKey []byte) (*agessh.Ed25519Recipient, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("recipient public key must be %d bytes, got %d", ed25519.PublicKeySize, len(publicKey))
	}
	sshPublicKey, err := ssh.NewPublicKey(ed25519.PublicKey(publicKey))
	if err != nil {
		return nil, fmt.Errorf("build ssh public key: %w", err)
	}
	recipient, err := agessh.NewEd25519Recipient(sshPublicKey)
	if err != nil {
		return nil, fmt.Errorf("build age recipient: %w", err)
	}
	return recipient, nil
}

func identityFromPrivateKey(privateKey []byte) (*agessh.Ed25519Identity, error) {
	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("private key must be %d bytes, got %d", ed25519.PrivateKeySize, len(privateKey))
	}
	identity, err := agessh.NewEd25519Identity(ed25519.PrivateKey(privateKey))
	if err != nil {
		return nil, fmt.Errorf("build age identity: %w", err)
	}
	return identity, nil
}
