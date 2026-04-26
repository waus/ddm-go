package proto

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseSyncBlobIDHex(t *testing.T) {
	t.Parallel()

	value := strings.Repeat("ab", SyncBlobIDSize)
	id, err := ParseSyncBlobIDHex(value)
	if err != nil {
		t.Fatalf("parse sync blob id: %v", err)
	}
	if got := id.Hex(); got != value {
		t.Fatalf("hex = %q, want %q", got, value)
	}
}

func TestParseMessageIndexNodeIDHex(t *testing.T) {
	t.Parallel()

	value := strings.Repeat("cd", MessageIndexNodeIDSize)
	id, err := ParseMessageIndexNodeIDHex(value)
	if err != nil {
		t.Fatalf("parse message index node id: %v", err)
	}
	if got := id.Hex(); got != value {
		t.Fatalf("hex = %q, want %q", got, value)
	}
}

func TestParseSyncBlobIDHexRejectsWrongSize(t *testing.T) {
	t.Parallel()

	if _, err := ParseSyncBlobIDHex("ab"); err == nil {
		t.Fatal("expected sync blob id size validation error")
	}
}

func TestParseMessageIndexNodeIDHexRejectsWrongSize(t *testing.T) {
	t.Parallel()

	if _, err := ParseMessageIndexNodeIDHex("cd"); err == nil {
		t.Fatal("expected message index node id size validation error")
	}
}

func TestMessageIndexNodeIDFromBytesCopiesInput(t *testing.T) {
	t.Parallel()

	raw := bytes.Repeat([]byte{0xab}, MessageIndexNodeIDSize)

	id, err := (MessageIndexNodeID{}).FromBytes(raw)
	if err != nil {
		t.Fatalf("from bytes: %v", err)
	}

	raw[0] = 0
	if id[0] != 0xab {
		t.Fatalf("id[0] = 0x%02x, want 0xab", id[0])
	}
	if id.Hex() != strings.Repeat("ab", MessageIndexNodeIDSize) {
		t.Fatalf("hex = %q", id.Hex())
	}
}

func TestMessageIndexNodeIDFromBytesRejectsWrongSize(t *testing.T) {
	t.Parallel()

	_, err := (MessageIndexNodeID{}).FromBytes(make([]byte, MessageIndexNodeIDSize-1))
	if err == nil {
		t.Fatal("expected size validation error")
	}
}

func TestMessageIndexNodeIDBytesReturnsCopy(t *testing.T) {
	t.Parallel()

	raw := bytes.Repeat([]byte{0xcd}, MessageIndexNodeIDSize)
	id, err := (MessageIndexNodeID{}).FromBytes(raw)
	if err != nil {
		t.Fatalf("from bytes: %v", err)
	}

	encoded := id.Bytes()
	encoded[0] = 0
	if id[0] != 0xcd {
		t.Fatalf("id[0] = 0x%02x, want 0xcd", id[0])
	}
	if got, want := id.String(), strings.Repeat("cd", MessageIndexNodeIDSize); got != want {
		t.Fatalf("string = %q, want %q", got, want)
	}
}
