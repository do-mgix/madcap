package ghost

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGhostWriteReadAndReplace(t *testing.T) {
	dir := t.TempDir()
	origPath := filepath.Join(dir, "video.mp4")
	if err := os.WriteFile(origPath, []byte("fake video payload"), 0o644); err != nil {
		t.Fatalf("write original file: %v", err)
	}

	want := Meta{
		DriveFileID: "1AbCdEfGhIjKlMnOpQrStUvWxYz",
		Hash:        "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262",
		Size:        123456,
	}

	mcgPath, err := ReplaceWithGhost(origPath, want)
	if err != nil {
		t.Fatalf("ReplaceWithGhost failed: %v", err)
	}
	if mcgPath != origPath+".mcg" {
		t.Fatalf("mcgPath = %q; want %q", mcgPath, origPath+".mcg")
	}
	if !IsGhostPath(mcgPath) {
		t.Errorf("IsGhostPath(%q) = false; want true", mcgPath)
	}
	if OriginalPath(mcgPath) != origPath {
		t.Errorf("OriginalPath(%q) = %q; want %q", mcgPath, OriginalPath(mcgPath), origPath)
	}

	// Original file should have been removed.
	if _, err := os.Stat(origPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("expected original file to be deleted, stat err = %v", err)
	}

	// Raw file should contain expected TOML keys.
	raw, err := os.ReadFile(mcgPath)
	if err != nil {
		t.Fatalf("read raw .mcg: %v", err)
	}
	for _, key := range []string{"drive_file_id", "hash", "size"} {
		if !strings.Contains(string(raw), key) {
			t.Errorf("expected TOML output to contain %q, got:\n%s", key, string(raw))
		}
	}

	got, err := Read(mcgPath)
	if err != nil {
		t.Fatalf("Read(.mcg) failed: %v", err)
	}
	if got != want {
		t.Errorf("Read(.mcg) = %+v; want %+v", got, want)
	}
}

func TestGhostValidation(t *testing.T) {
	dir := t.TempDir()
	badPath := filepath.Join(dir, "broken.mcg")
	if err := Write(badPath, Meta{DriveFileID: "", Hash: "abc", Size: 10}); !errors.Is(err, ErrInvalidGhostFile) {
		t.Errorf("expected ErrInvalidGhostFile for missing drive_file_id, got %v", err)
	}
	if err := os.WriteFile(badPath, []byte(`drive_file_id = "id1"`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(badPath); !errors.Is(err, ErrInvalidGhostFile) {
		t.Errorf("expected ErrInvalidGhostFile for missing hash, got %v", err)
	}
}
