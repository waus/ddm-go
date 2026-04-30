package config

import (
	"encoding/hex"
	"fmt"

	"github.com/waus/ddm-go/pkg/proto"
)

func ParseRecord(record proto.ConfigRecord) (proto.ConfigRuntime, error) {
	version, payloadBytes, err := recordParts(record)
	if err != nil {
		return proto.ConfigRuntime{}, err
	}
	switch version {
	case RecordVersionV1:
		payload, err := proto.ParseConfigV1Payload(payloadBytes)
		if err != nil {
			return proto.ConfigRuntime{}, err
		}
		if err := payload.VerifySignature(adminPublicKey); err != nil {
			return proto.ConfigRuntime{}, fmt.Errorf("%w: %v", ErrInvalidSignature, err)
		}
		return proto.ConfigRuntime{
			Version:      version,
			ConfigV1Core: payload.ConfigV1Core,
		}, nil
	default:
		return proto.ConfigRuntime{}, fmt.Errorf("%w %d; please update the client", ErrUnknownRecordVersion, version)
	}
}

func recordParts(record proto.ConfigRecord) (uint8, []byte, error) {
	version, err := record.Version()
	if err != nil {
		return 0, nil, err
	}
	payload, err := record.Payload()
	if err != nil {
		return 0, nil, err
	}
	return version, payload, nil
}

func mustDecodeHex(value string) []byte {
	raw, err := hex.DecodeString(value)
	if err != nil {
		panic(err)
	}
	return raw
}
