package proto

import "testing"

func TestParseStreamIDHex(t *testing.T) {
	t.Parallel()

	id, err := ParseStreamIDHex("0a1b2c3d")
	if err != nil {
		t.Fatalf("parse stream id: %v", err)
	}
	if id.Hex() != "0a1b2c3d" {
		t.Fatalf("unexpected stream hex: %s", id.Hex())
	}
}

func TestNormalizeStreamPrefix(t *testing.T) {
	t.Parallel()

	prefix, err := NormalizeStreamPrefix(" A1b ")
	if err != nil {
		t.Fatalf("normalize prefix: %v", err)
	}
	if prefix != "a1b" {
		t.Fatalf("unexpected normalized prefix: %q", prefix)
	}
}

func TestStreamIDMatchesPrefix(t *testing.T) {
	t.Parallel()

	id, err := ParseStreamIDHex("deadbeef")
	if err != nil {
		t.Fatalf("parse stream id: %v", err)
	}
	if !id.MatchesPrefix("DEAD") {
		t.Fatalf("expected prefix match")
	}
	if id.MatchesPrefix("beef") {
		t.Fatalf("expected prefix mismatch")
	}
}
