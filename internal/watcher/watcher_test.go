package watcher

import (
	"context"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"madcap/internal/config"
	"madcap/internal/drive"
)

type mockStorage struct {
	mu       sync.Mutex
	uploads  []string
	movedPar []string
	nextID   int
}

func (m *mockStorage) EnsureCapFolders(ctx context.Context, capID string) (drive.CapFolders, error) {
	return drive.CapFolders{
		RootID:     "root",
		CapID:      "cap-" + capID,
		LiveID:     "live-" + capID,
		ParallelID: "par-" + capID,
	}, nil
}

func (m *mockStorage) TrashCapFolder(ctx context.Context, capID, capFolderID string) (bool, error) {
	return true, nil
}

func (m *mockStorage) FindCapFolders(ctx context.Context, capID string) (*drive.CapFolders, error) {
	return nil, nil
}

func (m *mockStorage) ListRemoteCaps(ctx context.Context) ([]drive.RemoteCap, error) {
	return nil, nil
}

func (m *mockStorage) ListLiveFiles(ctx context.Context, liveFolderID string) ([]drive.RemoteFile, error) {
	return nil, nil
}

func (m *mockStorage) UploadFile(ctx context.Context, capID, liveFolderID, existingFileID, relPath, localPath, blake3Hash string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.uploads = append(m.uploads, capID+":"+relPath)
	if existingFileID != "" {
		return existingFileID, nil
	}
	m.nextID++
	return "drive-file-" + string(rune('0'+m.nextID)), nil
}

func (m *mockStorage) DownloadFile(ctx context.Context, fileID, destPath string) error { return nil }

func (m *mockStorage) MoveToParallel(ctx context.Context, fileID, parallelFolderID, relPath string, ttlDays int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.movedPar = append(m.movedPar, relPath)
	return nil
}

func (m *mockStorage) ListParallel(ctx context.Context, parallelFolderID string) ([]drive.ParallelItem, error) {
	return nil, nil
}

func (m *mockStorage) RestoreFromParallel(ctx context.Context, fileID, liveFolderID, origRelPath string) error {
	return nil
}

func (m *mockStorage) CleanupExpiredParallel(ctx context.Context, parallelFolderID string, now time.Time) (int, error) {
	return 0, nil
}

func setupTestCap(t *testing.T, dir, id, ignoreContent string) config.CapEntry {
	t.Helper()
	if err := os.MkdirAll(config.MetaDir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.DefaultCapConfig(id, "custom")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DriveCapFolderID = "cap-" + id
	cfg.DriveLiveFolderID = "live-" + id
	cfg.DriveParallelFolderID = "par-" + id
	if err := config.SaveCapConfig(dir, cfg); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config.CapIgnorePath(dir), []byte(ignoreContent), 0o644); err != nil {
		t.Fatal(err)
	}
	return config.CapEntry{ID: id, Path: dir, Profile: "custom"}
}

func TestNestedCapsDeduplicatedWatchesAndRouting(t *testing.T) {
	parentDir := t.TempDir()
	childDir := filepath.Join(parentDir, "Projetos", "app")
	if err := os.MkdirAll(filepath.Join(childDir, "src"), 0o755); err != nil {
		t.Fatal(err)
	}

	parentEntry := setupTestCap(t, parentDir, "home", "*.tmp\n")
	childEntry := setupTestCap(t, childDir, "app", "*.secret\n")

	mock := &mockStorage{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d, err := NewDaemon(ctx, mock, []config.CapEntry{parentEntry, childEntry}, Options{
		Debounce:    150 * time.Millisecond,
		SyncOnStart: false,
		Logger:      log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatalf("NewDaemon failed: %v", err)
	}
	defer d.Close()

	done := make(chan error, 1)
	go func() {
		done <- d.Run(ctx)
	}()

	// Wait briefly for watches to register.
	time.Sleep(150 * time.Millisecond)

	// Physical directories: parentDir, Projetos, app, src => exactly 4 unique watches (no duplicates).
	if got := d.WatchedDirCount(); got != 4 {
		t.Errorf("WatchedDirCount() = %d; want 4", got)
	}

	// File inside child cap should route to "app" cap, and child's ignore (*.secret) should apply.
	if err := os.WriteFile(filepath.Join(childDir, "src", "main.go"), []byte("package main"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(childDir, "src", "keys.secret"), []byte("nope"), 0o644); err != nil {
		t.Fatal(err)
	}
	// File in parent cap should route to "home".
	if err := os.WriteFile(filepath.Join(parentDir, "todo.txt"), []byte("buy milk"), 0o644); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mock.mu.Lock()
		n := len(mock.uploads)
		mock.mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	mock.mu.Lock()
	uploads := append([]string(nil), mock.uploads...)
	mock.mu.Unlock()

	hasHome := false
	hasApp := false
	for _, u := range uploads {
		if u == "home:todo.txt" {
			hasHome = true
		}
		if u == "app:src/main.go" {
			hasApp = true
		}
		if u == "app:src/keys.secret" {
			t.Errorf("ignored file keys.secret was uploaded")
		}
	}
	if !hasHome || !hasApp {
		t.Errorf("expected uploads home:todo.txt and app:src/main.go, got %v", uploads)
	}

	// Deleting synced file should trigger MoveToParallel.
	if err := os.Remove(filepath.Join(parentDir, "todo.txt")); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mock.mu.Lock()
		n := len(mock.movedPar)
		mock.mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	mock.mu.Lock()
	moved := append([]string(nil), mock.movedPar...)
	mock.mu.Unlock()
	if len(moved) != 1 || moved[0] != "todo.txt" {
		t.Errorf("expected MoveToParallel for todo.txt, got %v", moved)
	}

	cancel()
	<-done
}

func TestReloadCapsDetachesRemovedCapAndAllowsMetaDirDeletion(t *testing.T) {
	capDir := t.TempDir()
	entry := setupTestCap(t, capDir, "tempcap", "")

	mock := &mockStorage{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d, err := NewDaemon(ctx, mock, []config.CapEntry{entry}, Options{
		Debounce:    100 * time.Millisecond,
		SyncOnStart: false,
		Logger:      log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatalf("NewDaemon failed: %v", err)
	}
	defer d.Close()

	done := make(chan error, 1)
	go func() {
		done <- d.Run(ctx)
	}()

	time.Sleep(150 * time.Millisecond)
	if got := d.WatchedDirCount(); got != 1 {
		t.Fatalf("WatchedDirCount() = %d; want 1", got)
	}

	// Reload with empty cap list (simulating `madcap dispach tempcap` + SIGHUP).
	if err := d.ReloadCaps(ctx, nil); err != nil {
		t.Fatalf("ReloadCaps failed: %v", err)
	}
	if got := d.ActiveCapCount(); got != 0 {
		t.Errorf("ActiveCapCount() = %d; want 0", got)
	}
	if got := d.WatchedDirCount(); got != 0 {
		t.Errorf("WatchedDirCount() = %d; want 0", got)
	}

	// Removing .mc/ and editing files in capDir must NOT recreate .mc/state.db or upload anything.
	if err := os.RemoveAll(config.MetaDir(capDir)); err != nil {
		t.Fatalf("RemoveAll(.mc): %v", err)
	}
	if err := os.WriteFile(filepath.Join(capDir, "after.txt"), []byte("local only"), 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(250 * time.Millisecond)

	if _, err := os.Stat(config.MetaDir(capDir)); !os.IsNotExist(err) {
		t.Errorf("expected .mc/ NOT to be recreated after ReloadCaps, stat err = %v", err)
	}
	mock.mu.Lock()
	uploads := len(mock.uploads)
	mock.mu.Unlock()
	if uploads != 0 {
		t.Errorf("expected 0 uploads after Cap removal, got %d", uploads)
	}

	cancel()
	<-done
}
