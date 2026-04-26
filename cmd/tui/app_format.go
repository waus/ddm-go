package main

import (
	"encoding/hex"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/waus/ddm-go/pkg/proto"
)

func printablePayload(payloadType proto.MessageType, payload []byte) string {
	switch payloadType {
	case proto.MessageTypePlain, proto.MessageTypeMarkdown:
		if utf8.Valid(payload) {
			return sanitizeTerminalText(string(payload))
		}
	}
	previewLimit := min(len(payload), 48)
	preview := hex.EncodeToString(payload[:previewLimit])
	if len(payload) > previewLimit {
		preview += "..."
	}
	if preview == "" {
		return fmt.Sprintf("binary payload (%d bytes)", len(payload))
	}
	return fmt.Sprintf("binary payload (%d bytes): %s", len(payload), preview)
}

func sanitizeTerminalText(value string) string {
	var builder strings.Builder
	builder.Grow(len(value))
	for _, r := range value {
		switch {
		case r == '\n' || r == '\t':
			builder.WriteRune(r)
		case !unicode.IsPrint(r):
			continue
		default:
			builder.WriteRune(r)
		}
	}
	return builder.String()
}

func formatMessageIDAsUUID(messageID string) string {
	normalized := strings.TrimSpace(strings.ToLower(messageID))
	if len(normalized) != 32 {
		return messageID
	}
	if _, err := hex.DecodeString(normalized); err != nil {
		return messageID
	}
	return fmt.Sprintf(
		"%s-%s-%s-%s-%s",
		normalized[0:8],
		normalized[8:12],
		normalized[12:16],
		normalized[16:20],
		normalized[20:32],
	)
}

func shortAddress(address string) string {
	if len(address) <= 20 {
		return address
	}
	return address[:10] + "..." + address[len(address)-8:]
}

func truncateRunes(value string, limit int) string {
	if limit <= 0 {
		return ""
	}
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	if limit <= 3 {
		return string(runes[:limit])
	}
	return string(runes[:limit-3]) + "..."
}

func min(a int, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a int, b int) int {
	if a > b {
		return a
	}
	return b
}

func clampProgress(value float32) float64 {
	if value <= 0 {
		return 0
	}
	if value >= 1 {
		return 1
	}
	return float64(value)
}
