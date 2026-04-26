package config

import (
	"errors"

	"github.com/waus/ddm-go/pkg/proto"
)

const RecordVersionV1 uint8 = proto.ConfigRecordVersionV1

var (
	ErrUnknownRecordVersion = errors.New("unknown config record version")
	ErrInvalidSignature     = errors.New("invalid config signature")
	adminPublicKey          = mustDecodeHex("d9bf2148748a85c89da5aad8ee0b0fc2d105fd39d41a4c796536354f0ae2900c")
)
