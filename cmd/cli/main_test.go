package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/waus/ddm-go/internal/flagutil"
)

func TestUnexpectedPositionalArgumentDoesNotCreateDB(t *testing.T) {
	t.Parallel()

	workdir := t.TempDir()
	err := run([]string{"-workdir", workdir, "daemon"})
	if err == nil {
		t.Fatalf("expected positional argument error")
	}
	dbPath := filepath.Join(workdir, "ddmdb.sqlite")
	if _, statErr := os.Stat(dbPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected no db for invalid invocation, stat err=%v", statErr)
	}
}

func TestParseUpstreamsTrimsEmptyItems(t *testing.T) {
	t.Parallel()

	got := flagutil.ParseCommaSeparated(" http://one.test , , file:///tmp/ddm.sqlite ")
	want := []string{"http://one.test", "file:///tmp/ddm.sqlite"}
	if len(got) != len(want) {
		t.Fatalf("expected %d upstreams, got %d: %v", len(want), len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("upstream %d = %q, want %q", i, got[i], want[i])
		}
	}
}
