package usb

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestFindExternalStorageFiles(t *testing.T) {
	root := t.TempDir()
	volume := filepath.Join(root, "volume")
	if err := os.Mkdir(volume, 0o755); err != nil {
		t.Fatal(err)
	}

	expected := filepath.Join(volume, syncDatabaseFileName)
	if err := os.WriteFile(expected, []byte("not checked"), 0o644); err != nil {
		t.Fatal(err)
	}

	otherVolume := filepath.Join(root, "other")
	if err := os.Mkdir(otherVolume, 0o755); err != nil {
		t.Fatal(err)
	}

	if runtime.GOOS != "windows" {
		link := filepath.Join(otherVolume, syncDatabaseFileName)
		if err := os.Symlink(expected, link); err != nil {
			t.Fatal(err)
		}
	}

	files := findSyncFilesInChildDirs(context.Background(), []string{filepath.Join(root, "missing"), root})
	if len(files) != 1 {
		t.Fatalf("expected one file, got %d: %v", len(files), files)
	}
	if files[0] != pathToFileURL(expected) {
		t.Fatalf("expected %q, got %q", pathToFileURL(expected), files[0])
	}
}

func TestFindExternalStorageFilesInGrandchildDirs(t *testing.T) {
	root := t.TempDir()
	userDir := filepath.Join(root, "alice")
	deviceDir := filepath.Join(userDir, "thumb-drive")
	if err := os.MkdirAll(deviceDir, 0o755); err != nil {
		t.Fatal(err)
	}

	expected := filepath.Join(deviceDir, syncDatabaseFileName)
	if err := os.WriteFile(expected, []byte("not checked"), 0o644); err != nil {
		t.Fatal(err)
	}

	oldLayoutDir := filepath.Join(root, "old-volume")
	if err := os.Mkdir(oldLayoutDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(oldLayoutDir, syncDatabaseFileName), []byte("not checked"), 0o644); err != nil {
		t.Fatal(err)
	}

	files := findSyncFilesInGrandchildDirs(context.Background(), []string{filepath.Join(root, "missing"), root})
	if len(files) != 1 {
		t.Fatalf("expected one file, got %d: %v", len(files), files)
	}
	if files[0] != pathToFileURL(expected) {
		t.Fatalf("expected %q, got %q", pathToFileURL(expected), files[0])
	}
}

func TestFindExternalStorageFilesCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	files := findSyncFilesInChildDirs(ctx, []string{t.TempDir()})
	if len(files) != 0 {
		t.Fatalf("expected no files after cancellation, got %v", files)
	}
}

func TestFindExternalStorageFilesGrandchildDirsCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	files := findSyncFilesInGrandchildDirs(ctx, []string{t.TempDir()})
	if len(files) != 0 {
		t.Fatalf("expected no files after cancellation, got %v", files)
	}
}
