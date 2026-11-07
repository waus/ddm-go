package proto

import (
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"regexp"
)

const (
	// Message and payload sizes.
	MaxMessagePayloadBytes = 640 * 1024 // 640 KiB.
	maxCBORNestedLevels    = 16
	maxCBORArrayElements   = 64
	maxCBORMapPairs        = 16

	maxConfigPayloadBytes    = 4 * 1024
	maxSignedMessageBytes    = 2 * 1024 * 1024
	maxEncryptedMessageBytes = 2 * 1024 * 1024
	maxPowEnvelopeBytes      = 2 * 1024 * 1024

	// Protocol wire constants.
	// UnencryptedMessageMagic marks plaintext protocol payloads.
	UnencryptedMessageMagic uint32 = 0x77617573

	UnencryptedMessageVersionV1 uint8 = 1
	EncryptedMessageVersionV1   uint8 = 1
	PowEnvelopeVersionV1        uint8 = 1
	PowProofComponentSize             = 128
	PowModulusSize                    = 128

	AddressVersionV1          uint8 = 176
	addressDisplayPayloadSize       = 34
	addressDisplaySize              = addressDisplayPayloadSize + 1

	AddressPolicyAckExpected uint8 = 1 << 0
	addressPolicyKnownMask   uint8 = AddressPolicyAckExpected

	ConfigRecordVersionV1 uint8 = 1

	PowAlgorithmVDFRSA PowAlgorithm = 1

	MessageTypePlain    MessageType = 0
	MessageTypeMarkdown MessageType = 1
	MessageTypeBinary   MessageType = 2
	MessageTypeAck      MessageType = 3

	messageIndexChildSlotCount          = 16
	messageIndexNodeBranchTagNum uint64 = 40000
	messageIndexNodeLeafTagNum   uint64 = 40001

	SyncBlobIDSize         = 36
	MessageIndexNodeIDSize = sha256.Size
)

var (
	deterministicCBOR = mustDeterministicCBORMode()
	decodedCBOR       = mustCBORDecodeMode()

	addressEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)
	ErrBadAddress   = errors.New("invalid address")

	ErrSyncBlobExpired           = errors.New("sync blob is expired")
	ErrSyncSourceUnavailable     = errors.New("sync source is not available")
	ErrSyncSourceRequestFailed   = errors.New("sync source request failed")
	ErrSyncSourceInvalidResponse = errors.New("sync source returned invalid response")

	streamHexPrefixRe = regexp.MustCompile(`^[0-9a-f]*$`)

	errPowScaleDivisorZero  = simpleError("pow_scale_divisor must not be zero")
	errConfigSignatureEmpty = simpleError("config signature must not be empty")
	errConfigRecordEmpty    = simpleError("config record must not be empty")
	errConfigPayloadEmpty   = simpleError("config payload must not be empty")
)

const MaxSyncCoveragePrefixes = 256
