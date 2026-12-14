package ghost

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/BurntSushi/toml"
)

const Extension = ".mcg"

var ErrInvalidGhostFile = errors.New("invalid ghost (.mcg) file")

// Meta represents the TOML contents of a .mcg ghost stub file.
type Meta struct {
	DriveFileID string `toml:"drive_file_id"`
	Hash        string `toml:"hash"`
	Size        int64  `toml:"size"`
}

// IsGhostPath reports whether path has the .mcg ghost suffix.
func IsGhostPath(path string) bool {
	return strings.HasSuffix(path, Extension)
}

// GhostPath returns <originalPath>.mcg (or path unchanged if already .mcg).
func GhostPath(originalPath string) string {
	if IsGhostPath(originalPath) {
		return originalPath
	}
	return originalPath + Extension
}

// OriginalPath strips the .mcg suffix if present.
func OriginalPath(path string) string {
	return strings.TrimSuffix(path, Extension)
}

// Write encodes Meta as TOML and atomically writes it to mcgPath.
func Write(mcgPath string, meta Meta) error {
	if strings.TrimSpace(meta.DriveFileID) == "" {
		return fmt.Errorf("%w: missing drive_file_id", ErrInvalidGhostFile)
	}
	if strings.TrimSpace(meta.Hash) == "" {
		return fmt.Errorf("%w: missing hash", ErrInvalidGhostFile)
	}
	if meta.Size < 0 {
		return fmt.Errorf("%w: negative size", ErrInvalidGhostFile)
	}

	dir := filepath.Dir(mcgPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create ghost parent dir: %w", err)
	}

	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(meta); err != nil {
		return fmt.Errorf("encode ghost metadata: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".mc.tmp.*")
	if err != nil {
		return fmt.Errorf("create temp ghost file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }

	if _, err := tmp.Write(buf.Bytes()); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpPath, mcgPath); err != nil {
		cleanup()
		return err
	}
	return nil
}

// Read parses and validates a .mcg TOML file.
func Read(mcgPath string) (Meta, error) {
	var meta Meta
	if _, err := toml.DecodeFile(mcgPath, &meta); err != nil {
		return Meta{}, fmt.Errorf("read ghost file %s: %w", mcgPath, err)
	}
	if strings.TrimSpace(meta.DriveFileID) == "" {
		return Meta{}, fmt.Errorf("%w: missing drive_file_id in %s", ErrInvalidGhostFile, mcgPath)
	}
	if strings.TrimSpace(meta.Hash) == "" {
		return Meta{}, fmt.Errorf("%w: missing hash in %s", ErrInvalidGhostFile, mcgPath)
	}
	if meta.Size < 0 {
		return Meta{}, fmt.Errorf("%w: negative size in %s", ErrInvalidGhostFile, mcgPath)
	}
	return meta, nil
}

// ReplaceWithGhost writes <originalPath>.mcg and removes originalPath from disk.
func ReplaceWithGhost(originalPath string, meta Meta) (string, error) {
	mcgPath := GhostPath(originalPath)
	if err := Write(mcgPath, meta); err != nil {
		return "", err
	}
	if err := os.Remove(originalPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		// Roll back the created .mcg if we failed to remove the original file.
		_ = os.Remove(mcgPath)
		return "", fmt.Errorf("remove original file after creating ghost: %w", err)
	}
	return mcgPath, nil
}
