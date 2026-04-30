package config

import (
	"errors"

	"github.com/waus/ddm-go/pkg/proto"
)

const RecordVersionV1 uint8 = proto.ConfigRecordVersionV1

var (
	ErrUnknownRecordVersion = errors.New("unknown config record version")
	ErrInvalidSignature     = errors.New("invalid config signature")
	adminPublicKey          = mustDecodeHex("28791c5afb2c1ae4da98bb58331e0e7ca386a8e5bbc04c07b66c02b316b7cde0")
)
