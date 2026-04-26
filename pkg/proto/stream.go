package proto

import (
	"encoding/hex"
	"fmt"
	"strings"
)

func NormalizeStreamPrefix(prefix string) (string, error) {
	prefix = strings.ToLower(strings.TrimSpace(prefix))
	if prefix == "" {
		return "", nil
	}
	if len(prefix) > 8 {
		return "", fmt.Errorf("stream prefix must be at most 8 hex chars")
	}
	if !streamHexPrefixRe.MatchString(prefix) {
		return "", fmt.Errorf("stream prefix must contain only hex chars [0-9a-f]")
	}
	return prefix, nil
}

func ParseStreamIDHex(s string) (StreamID, error) {
	s = strings.TrimSpace(s)
	if len(s) != 8 {
		return 0, fmt.Errorf("stream hex must be exactly 8 chars")
	}
	buf, err := hex.DecodeString(s)
	if err != nil {
		return 0, fmt.Errorf("decode stream hex: %w", err)
	}
	return StreamID(uint32(buf[0])<<24 | uint32(buf[1])<<16 | uint32(buf[2])<<8 | uint32(buf[3])), nil
}

func (s StreamID) MatchesPrefix(prefix string) bool {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return true
	}
	return strings.HasPrefix(s.Hex(), strings.ToLower(prefix))
}
