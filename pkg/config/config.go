package config

import (
	"encoding/hex"
	"fmt"
	"time"

	"github.com/waus/ddm-go/pkg/proto"
)

func ValidateRecord(record proto.ConfigRecord) error {
	switch record.Version {
	case RecordVersionV1:
		payload, err := proto.ParseConfigV1Payload(record.Payload)
		if err != nil {
			return err
		}
		if err := payload.VerifySignature(adminPublicKey); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidSignature, err)
		}
		return nil
	default:
		return fmt.Errorf("%w %d; please update the client", ErrUnknownRecordVersion, record.Version)
	}
}

func Metadata(record proto.ConfigRecord) (seqNo uint64, activeFrom time.Time, err error) {
	switch record.Version {
	case RecordVersionV1:
		payload, parseErr := proto.ParseConfigV1Payload(record.Payload)
		if parseErr != nil {
			return 0, time.Time{}, parseErr
		}
		return payload.SeqNo, payload.ActiveFrom.UTC(), nil
	default:
		return 0, time.Time{}, fmt.Errorf("%w %d; please update the client", ErrUnknownRecordVersion, record.Version)
	}
}

func ResolveRuntime(record proto.ConfigRecord) (proto.ConfigRuntime, error) {
	switch record.Version {
	case RecordVersionV1:
		if err := ValidateRecord(record); err != nil {
			return proto.ConfigRuntime{}, err
		}
		payload, err := proto.ParseConfigV1Payload(record.Payload)
		if err != nil {
			return proto.ConfigRuntime{}, err
		}
		return proto.ConfigRuntime{
			Version:      record.Version,
			ConfigV1Core: payload.ConfigV1Core,
		}, nil
	default:
		return proto.ConfigRuntime{}, fmt.Errorf("%w %d; please update the client", ErrUnknownRecordVersion, record.Version)
	}
}

func mustDecodeHex(value string) []byte {
	raw, err := hex.DecodeString(value)
	if err != nil {
		panic(err)
	}
	return raw
}
