package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"madcap/internal/config"
	"madcap/internal/drive"
	"madcap/internal/ghost"
	"madcap/internal/store"
)

type stubStorage struct {
	trashedCapID    string
	trashedFolderID string
	trashCalled     bool
	trashResult     bool
	trashErr        error
}

func (s *stubStorage) EnsureCapFolders(ctx context.Context, capID string) (drive.CapFolders, error) {
	return drive.CapFolders{}, nil
}

func (s *stubStorage) FindCapFolders(ctx context.Context, capID string) (*drive.CapFolders, error) {
	return nil, nil
}

func (s *stubStorage) ListRemoteCaps(ctx context.Context) ([]drive.RemoteCap, error) {
	return nil, nil
}

func (s *stubStorage) ListLiveFiles(ctx context.Context, liveFolderID string) ([]drive.RemoteFile, error) {
	return nil, nil
}

func (s *stubStorage) TrashCapFolder(ctx context.Context, capID, capFolderID string) (bool, error) {
	s.trashCalled = true
	s.trashedCapID = capID
	s.trashedFolderID = capFolderID
	return s.trashResult, s.trashErr
}

func (s *stubStorage) UploadFile(ctx context.Context, capID, liveFolderID, existingFileID, relPath, localPath, blake3Hash string) (string, error) {
	return "", nil
}
func (s *stubStorage) DownloadFile(ctx context.Context, fileID, destPath string) error { return nil }
func (s *stubStorage) MoveToParallel(ctx context.Context, fileID, parallelFolderID, relPath string, ttlDays int) error {
	return nil
}
func (s *stubStorage) ListParallel(ctx context.Context, parallelFolderID string) ([]drive.ParallelItem, error) {
	return nil, nil
}
func (s *stubStorage) RestoreFromParallel(ctx context.Context, fileID, liveFolderID, origRelPath string) error {
	return nil
}
func (s *stubStorage) CleanupExpiredParallel(ctx context.Context, parallelFolderID string, now time.Time) (int, error) {
	return 0, nil
}

func createTestCap(t *testing.T, dir, id, profile, driveCapFolderID string) string {
	t.Helper()
	if err := os.MkdirAll(config.MetaDir(dir), 0o755); err != nil {
		t.Fatalf("mkdir .mc: %v", err)
	}
	cfg, err := config.DefaultCapConfig(id, profile)
	if err != nil {
		t.Fatalf("DefaultCapConfig: %v", err)
	}
	cfg.DriveCapFolderID = driveCapFolderID
	if err := config.SaveCapConfig(dir, cfg); err != nil {
		t.Fatalf("SaveCapConfig: %v", err)
	}
	if err := os.WriteFile(config.CapIgnorePath(dir), []byte(config.DefaultIgnoreContent(profile)), 0o644); err != nil {
		t.Fatalf("write ignore: %v", err)
	}
	st, err := store.Open(config.CapStateDBPath(dir))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	if err := config.RegisterCap(config.CapEntry{
		ID:      id,
		Path:    dir,
		Profile: profile,
	}); err != nil {
		t.Fatalf("RegisterCap: %v", err)
	}
	return dir
}

func TestDispachCommandMetadata(t *testing.T) {
	if dispachCmd.Name() != "dispach" {
		t.Errorf("command name = %q; want %q", dispachCmd.Name(), "dispach")
	}
	if !dispachCmd.HasAlias("dispatch") {
		t.Errorf("expected 'dispatch' alias on dispach command")
	}
}

func TestRunDispachSuccessPreservesUserFiles(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())

	capAlpha := createTestCap(t, filepath.Join(t.TempDir(), "alpha"), "alpha", "dev", "drive-cap-alpha")
	capBeta := createTestCap(t, filepath.Join(t.TempDir(), "beta"), "beta", "user", "drive-cap-beta")

	// Create normal user files inside alpha.
	docPath := filepath.Join(capAlpha, "docs", "readme.txt")
	if err := os.MkdirAll(filepath.Dir(docPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(docPath, []byte("conteudo importante"), 0o644); err != nil {
		t.Fatal(err)
	}
	rootFile := filepath.Join(capAlpha, "nota.md")
	if err := os.WriteFile(rootFile, []byte("# ola"), 0o644); err != nil {
		t.Fatal(err)
	}

	stub := &stubStorage{trashResult: true}
	var out bytes.Buffer
	err := runDispach(context.Background(), dispachOptions{
		CapID:  "alpha",
		Force:  false,
		Remote: false,
		StorageFactory: func(ctx context.Context) (drive.Storage, error) {
			return stub, nil
		},
		Out: &out,
	})
	if err != nil {
		t.Fatalf("runDispach failed: %v", err)
	}

	// alpha must be removed from caps.toml, while beta remains.
	reg, err := config.LoadCapsRegistry()
	if err != nil {
		t.Fatalf("LoadCapsRegistry: %v", err)
	}
	if len(reg.Caps) != 1 || reg.Caps[0].ID != "beta" {
		t.Fatalf("expected only beta in caps.toml, got %+v", reg.Caps)
	}

	// alpha/.mc must be removed; beta/.mc must remain untouched.
	if _, err := os.Stat(config.MetaDir(capAlpha)); !os.IsNotExist(err) {
		t.Errorf("expected %s to be deleted, stat err = %v", config.MetaDir(capAlpha), err)
	}
	if _, err := os.Stat(config.MetaDir(capBeta)); err != nil {
		t.Errorf("expected beta .mc/ to remain intact, stat err = %v", err)
	}

	// User files inside alpha must remain untouched.
	gotDoc, err := os.ReadFile(docPath)
	if err != nil || string(gotDoc) != "conteudo importante" {
		t.Errorf("expected user file %s preserved, got %q (err=%v)", docPath, string(gotDoc), err)
	}
	gotRoot, err := os.ReadFile(rootFile)
	if err != nil || string(gotRoot) != "# ola" {
		t.Errorf("expected user file %s preserved, got %q (err=%v)", rootFile, string(gotRoot), err)
	}

	// Remote Drive should NOT be touched when --remote is false.
	if stub.trashCalled {
		t.Errorf("expected TrashCapFolder not to be called without --remote")
	}
}

func TestRunDispachBlocksOnGhostWithoutForceAndSucceedsWithForce(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())

	capDir := createTestCap(t, filepath.Join(t.TempDir(), "media"), "media", "user", "drive-cap-media")

	// Write a .mcg ghost file on disk AND mark the same file as is_ghost = 1 in state.db
	// plus a second ghost only in state.db to verify deduplication + DB detection.
	mcgPath := filepath.Join(capDir, "video.mp4.mcg")
	if err := ghost.Write(mcgPath, ghost.Meta{
		DriveFileID: "drv-1",
		Hash:        "abc123",
		Size:        1024,
	}); err != nil {
		t.Fatalf("ghost.Write: %v", err)
	}
	st, err := store.Open(config.CapStateDBPath(capDir))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	if err := st.UpsertFile(store.FileRecord{
		RelPath:     "video.mp4",
		Blake3Hash:  "abc123",
		Size:        1024,
		DriveFileID: "drv-1",
		IsGhost:     true,
	}); err != nil {
		t.Fatalf("UpsertFile 1: %v", err)
	}
	if err := st.UpsertFile(store.FileRecord{
		RelPath:     "archive.iso",
		Blake3Hash:  "def456",
		Size:        2048,
		DriveFileID: "drv-2",
		IsGhost:     true,
	}); err != nil {
		t.Fatalf("UpsertFile 2: %v", err)
	}
	_ = st.Close()

	// Without --force: must abort and report 2 ghost files (deduplicated video.mp4 + archive.iso).
	var out bytes.Buffer
	err = runDispach(context.Background(), dispachOptions{
		CapID: "media",
		Force: false,
		Out:   &out,
	})
	if err == nil {
		t.Fatalf("expected error when ghosts exist without --force, got nil")
	}
	msg := err.Error()
	for _, want := range []string{"2 arquivo(s) ghost", "madcap fetch", "--force"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q should contain %q", msg, want)
		}
	}

	// Cap must still be registered and .mc/ must still exist after abort.
	reg, err := config.LoadCapsRegistry()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := config.FindCapByID("media", reg.Caps); !ok {
		t.Errorf("cap 'media' should remain in caps.toml after aborted dispach")
	}
	if _, err := os.Stat(config.MetaDir(capDir)); err != nil {
		t.Errorf(".mc/ should remain intact after aborted dispach: %v", err)
	}

	// With --force: must succeed, remove .mc/ and unregister, while preserving .mcg on disk.
	err = runDispach(context.Background(), dispachOptions{
		CapID: "media",
		Force: true,
		Out:   &out,
	})
	if err != nil {
		t.Fatalf("runDispach with --force failed: %v", err)
	}
	reg, err = config.LoadCapsRegistry()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := config.FindCapByID("media", reg.Caps); ok {
		t.Errorf("cap 'media' should be removed from caps.toml with --force")
	}
	if _, err := os.Stat(config.MetaDir(capDir)); !os.IsNotExist(err) {
		t.Errorf("expected .mc/ removed with --force, got err=%v", err)
	}
	if _, err := os.Stat(mcgPath); err != nil {
		t.Errorf("expected user .mcg file preserved on disk: %v", err)
	}
}

func TestRunDispachNonExistentCapListsAvailableIDs(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())

	// Empty registry case.
	err := runDispach(context.Background(), dispachOptions{CapID: "ghost-cap"})
	if err == nil {
		t.Fatalf("expected error for missing cap on empty registry")
	}
	if !strings.Contains(err.Error(), "nenhum Cap registrado") {
		t.Errorf("unexpected error message for empty registry: %v", err)
	}

	// Populated registry case.
	createTestCap(t, filepath.Join(t.TempDir(), "b"), "bravo", "user", "")
	createTestCap(t, filepath.Join(t.TempDir(), "a"), "alpha", "dev", "")

	err = runDispach(context.Background(), dispachOptions{CapID: "charlie"})
	if err == nil {
		t.Fatalf("expected error for missing cap 'charlie'")
	}
	msg := err.Error()
	for _, want := range []string{"charlie", "alpha", "bravo"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q should mention %q", msg, want)
		}
	}
}

func TestRunDispachRemoteTrashesDriveFolder(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())

	capDir := createTestCap(t, filepath.Join(t.TempDir(), "cloud"), "cloud", "dev", "drv-folder-123")
	stub := &stubStorage{trashResult: true}
	var out bytes.Buffer

	err := runDispach(context.Background(), dispachOptions{
		CapID:  "cloud",
		Remote: true,
		StorageFactory: func(ctx context.Context) (drive.Storage, error) {
			return stub, nil
		},
		Out: &out,
	})
	if err != nil {
		t.Fatalf("runDispach --remote failed: %v", err)
	}
	if !stub.trashCalled {
		t.Fatalf("expected TrashCapFolder to be called with --remote")
	}
	if stub.trashedCapID != "cloud" || stub.trashedFolderID != "drv-folder-123" {
		t.Errorf("TrashCapFolder called with (%q, %q); want (%q, %q)",
			stub.trashedCapID, stub.trashedFolderID, "cloud", "drv-folder-123")
	}
	if _, err := os.Stat(config.MetaDir(capDir)); !os.IsNotExist(err) {
		t.Errorf("expected .mc/ removed after --remote dispach")
	}
}
