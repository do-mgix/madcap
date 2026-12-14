package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zeebo/blake3"

	"madcap/internal/config"
	"madcap/internal/drive"
	"madcap/internal/ghost"
	"madcap/internal/ipc"
	"madcap/internal/store"
)

type memoryDriveStorage struct {
	mu           sync.Mutex
	remoteCaps   []drive.RemoteCap
	capFolders   map[string]*drive.CapFolders
	liveFiles    map[string][]drive.RemoteFile
	fileContents map[string][]byte // driveFileID -> raw content
	uploads      []string
	nextID       int
	onListLive   func()
}

func newMemoryDriveStorage() *memoryDriveStorage {
	return &memoryDriveStorage{
		capFolders:   make(map[string]*drive.CapFolders),
		liveFiles:    make(map[string][]drive.RemoteFile),
		fileContents: make(map[string][]byte),
	}
}

func (m *memoryDriveStorage) EnsureCapFolders(ctx context.Context, capID string) (drive.CapFolders, error) {
	return drive.CapFolders{
		RootID:     "root",
		CapID:      "cap-" + capID,
		LiveID:     "live-" + capID,
		ParallelID: "par-" + capID,
	}, nil
}

func (m *memoryDriveStorage) FindCapFolders(ctx context.Context, capID string) (*drive.CapFolders, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if f, ok := m.capFolders[capID]; ok {
		cp := *f
		return &cp, nil
	}
	return nil, nil
}

func (m *memoryDriveStorage) ListRemoteCaps(ctx context.Context) ([]drive.RemoteCap, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]drive.RemoteCap(nil), m.remoteCaps...), nil
}

func (m *memoryDriveStorage) ListLiveFiles(ctx context.Context, liveFolderID string) ([]drive.RemoteFile, error) {
	if m.onListLive != nil {
		m.onListLive()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]drive.RemoteFile(nil), m.liveFiles[liveFolderID]...), nil
}

func (m *memoryDriveStorage) TrashCapFolder(ctx context.Context, capID, capFolderID string) (bool, error) {
	return true, nil
}

func (m *memoryDriveStorage) UploadFile(ctx context.Context, capID, liveFolderID, existingFileID, relPath, localPath, blake3Hash string) (string, error) {
	data, err := os.ReadFile(localPath)
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.uploads = append(m.uploads, relPath)
	id := existingFileID
	if id == "" {
		m.nextID++
		id = fmt.Sprintf("drv-%d", m.nextID)
	}
	m.fileContents[id] = data
	return id, nil
}

func (m *memoryDriveStorage) DownloadFile(ctx context.Context, fileID, destPath string) error {
	m.mu.Lock()
	data, ok := m.fileContents[fileID]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("file %s not found in memory storage", fileID)
	}
	return os.WriteFile(destPath, data, 0o644)
}

func (m *memoryDriveStorage) MoveToParallel(ctx context.Context, fileID, parallelFolderID, relPath string, ttlDays int) error {
	return nil
}
func (m *memoryDriveStorage) ListParallel(ctx context.Context, parallelFolderID string) ([]drive.ParallelItem, error) {
	return nil, nil
}
func (m *memoryDriveStorage) RestoreFromParallel(ctx context.Context, fileID, liveFolderID, origRelPath string) error {
	return nil
}
func (m *memoryDriveStorage) CleanupExpiredParallel(ctx context.Context, parallelFolderID string, now time.Time) (int, error) {
	return 0, nil
}

func blake3Hex(data []byte) string {
	sum := blake3.Sum256(data)
	return fmt.Sprintf("%x", sum[:])
}

func TestClassifyFetchTarget(t *testing.T) {
	workDir := t.TempDir()
	subDir := filepath.Join(workDir, "midia")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	mcgPath := filepath.Join(subDir, "clip.mp4.mcg")
	if err := ghost.Write(mcgPath, ghost.Meta{DriveFileID: "d1", Hash: "h1", Size: 10}); err != nil {
		t.Fatal(err)
	}

	// 1. Explicit .mcg file.
	kind, resolved, err := classifyFetchTarget(filepath.Join("midia", "clip.mp4.mcg"), false, workDir)
	if err != nil || kind != fetchTargetGhostFile || resolved != mcgPath {
		t.Errorf("explicit .mcg: got (%v, %q, %v); want (ghostFile, %q, nil)", kind, resolved, err, mcgPath)
	}

	// 2. Implicit original name matching existing .mcg file.
	kind, resolved, err = classifyFetchTarget(filepath.Join("midia", "clip.mp4"), false, workDir)
	if err != nil || kind != fetchTargetGhostFile || resolved != mcgPath {
		t.Errorf("implicit .mcg: got (%v, %q, %v); want (ghostFile, %q, nil)", kind, resolved, err, mcgPath)
	}

	// 3. Directory ("." and "./midia").
	kind, resolved, err = classifyFetchTarget(".", false, workDir)
	if err != nil || kind != fetchTargetDir || resolved != workDir {
		t.Errorf("dir '.': got (%v, %q, %v); want (dir, %q, nil)", kind, resolved, err, workDir)
	}
	kind, resolved, err = classifyFetchTarget("./midia", false, workDir)
	if err != nil || kind != fetchTargetDir || resolved != subDir {
		t.Errorf("dir './midia': got (%v, %q, %v); want (dir, %q, nil)", kind, resolved, err, subDir)
	}

	// 4. Remote <cap-id> (does not exist locally).
	kind, resolved, err = classifyFetchTarget("notebook-casa", false, workDir)
	if err != nil || kind != fetchTargetRemoteCap || resolved != "notebook-casa" {
		t.Errorf("remote cap: got (%v, %q, %v); want (remoteCap, notebook-casa, nil)", kind, resolved, err)
	}

	// 5. Remote <cap-id> with --here even if a local dir with the same name exists.
	kind, resolved, err = classifyFetchTarget("midia", true, workDir)
	if err != nil || kind != fetchTargetRemoteCap || resolved != "midia" {
		t.Errorf("remote cap --here: got (%v, %q, %v); want (remoteCap, midia, nil)", kind, resolved, err)
	}
}

func TestRunFetchDirectoryRecursiveRespectsIgnore(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())
	capDir := createTestCap(t, filepath.Join(t.TempDir(), "proj"), "proj", "custom", "cap-proj")

	// Ignore "ignored_dir/" and "*.skip".
	if err := os.WriteFile(config.CapIgnorePath(capDir), []byte("ignored_dir/\n*.skip\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mem := newMemoryDriveStorage()
	contentA := []byte("alpha video content")
	contentB := []byte("beta nested doc")
	mem.fileContents["id-a"] = contentA
	mem.fileContents["id-b"] = contentB

	if err := ghost.Write(filepath.Join(capDir, "a.mp4.mcg"), ghost.Meta{
		DriveFileID: "id-a",
		Hash:        blake3Hex(contentA),
		Size:        int64(len(contentA)),
	}); err != nil {
		t.Fatal(err)
	}
	if err := ghost.Write(filepath.Join(capDir, "sub", "b.txt.mcg"), ghost.Meta{
		DriveFileID: "id-b",
		Hash:        blake3Hex(contentB),
		Size:        int64(len(contentB)),
	}); err != nil {
		t.Fatal(err)
	}
	// Ignored ghosts must not be fetched.
	ignoredMcg := filepath.Join(capDir, "ignored_dir", "secret.bin.mcg")
	if err := ghost.Write(ignoredMcg, ghost.Meta{
		DriveFileID: "missing-id",
		Hash:        "deadbeef",
		Size:        10,
	}); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	err := runFetch(context.Background(), fetchOptions{
		Target:  ".",
		WorkDir: capDir,
		StorageFactory: func(ctx context.Context) (drive.Storage, error) {
			return mem, nil
		},
		Out: &out,
	})
	if err != nil {
		t.Fatalf("runFetch dir failed: %v", err)
	}

	// Both non-ignored files must be materialized and their .mcg stubs removed.
	gotA, err := os.ReadFile(filepath.Join(capDir, "a.mp4"))
	if err != nil || string(gotA) != string(contentA) {
		t.Errorf("a.mp4 not restored properly: %q (%v)", string(gotA), err)
	}
	gotB, err := os.ReadFile(filepath.Join(capDir, "sub", "b.txt"))
	if err != nil || string(gotB) != string(contentB) {
		t.Errorf("sub/b.txt not restored properly: %q (%v)", string(gotB), err)
	}
	if _, err := os.Stat(filepath.Join(capDir, "a.mp4.mcg")); !os.IsNotExist(err) {
		t.Errorf("a.mp4.mcg should be removed")
	}
	if _, err := os.Stat(ignoredMcg); err != nil {
		t.Errorf("ignored .mcg should remain untouched: %v", err)
	}
	if !strings.Contains(out.String(), "[1/2] baixando") || !strings.Contains(out.String(), "[2/2] baixando") {
		t.Errorf("expected progress lines in output, got:\n%s", out.String())
	}
}

func TestRunFetchRemoteCapPullFirstGhostMode(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())
	workDir := t.TempDir()

	mem := newMemoryDriveStorage()
	mem.capFolders["remote-app"] = &drive.CapFolders{
		RootID:     "root",
		CapID:      "cap-remote-app",
		LiveID:     "live-remote-app",
		ParallelID: "par-remote-app",
	}
	mem.liveFiles["live-remote-app"] = []drive.RemoteFile{
		{FileID: "f1", RelPath: "README.md", Size: 120, Hash: "hash-readme", Mtime: 1000},
		{FileID: "f2", RelPath: "assets/video.mp4", Size: 5000000, Hash: "hash-video", Mtime: 2000},
	}

	// Verify pull-first: while ListLiveFiles runs, remote-app MUST NOT yet be in caps.toml.
	registeredTooEarly := false
	mem.onListLive = func() {
		reg, _ := config.LoadCapsRegistry()
		if _, exists := config.FindCapByID("remote-app", reg.Caps); exists {
			registeredTooEarly = true
		}
	}

	daemonNotified := false
	var out bytes.Buffer
	err := runFetch(context.Background(), fetchOptions{
		Target:  "remote-app",
		WorkDir: workDir,
		StorageFactory: func(ctx context.Context) (drive.Storage, error) {
			return mem, nil
		},
		NotifyDaemon: func() (int, bool, string) {
			daemonNotified = true
			return 4242, true, ""
		},
		Out: &out,
	})
	if err != nil {
		t.Fatalf("runFetch remote cap failed: %v", err)
	}
	if registeredTooEarly {
		t.Errorf("pull-first violation: cap was registered in caps.toml before ghost stubs were populated")
	}
	if !daemonNotified {
		t.Errorf("expected daemon reload notification after remote cap attachment")
	}

	destDir := filepath.Join(workDir, "remote-app")
	// Real heavy files must NOT exist; only .mcg ghost files should exist.
	if _, err := os.Stat(filepath.Join(destDir, "assets", "video.mp4")); !os.IsNotExist(err) {
		t.Errorf("heavy file should not be downloaded in ghost mode")
	}
	meta, err := ghost.Read(filepath.Join(destDir, "assets", "video.mp4.mcg"))
	if err != nil {
		t.Fatalf("ghost.Read failed: %v", err)
	}
	if meta.DriveFileID != "f2" || meta.Hash != "hash-video" || meta.Size != 5000000 {
		t.Errorf("unexpected ghost meta: %+v", meta)
	}

	// Verify state.db has is_ghost = 1 for both files.
	st, err := store.Open(config.CapStateDBPath(destDir))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	stats, err := st.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.TrackedFiles != 2 || stats.GhostFiles != 2 {
		t.Errorf("state.db stats = %+v; want 2 tracked, 2 ghosts", stats)
	}

	// Verify registered in caps.toml.
	reg, err := config.LoadCapsRegistry()
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := config.FindCapByID("remote-app", reg.Caps)
	if !ok || entry.Path != destDir {
		t.Errorf("expected remote-app registered at %s, got %+v (ok=%v)", destDir, entry, ok)
	}
}

func TestRunGhostDirectoryPreservesMetaAndRespectsIgnore(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())
	capDir := createTestCap(t, filepath.Join(t.TempDir(), "vault"), "vault", "custom", "cap-vault")

	// Configure .mc/ignore.
	if err := os.WriteFile(config.CapIgnorePath(capDir), []byte("cache/\n*.tmp\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Regular files that SHOULD become ghosts.
	f1 := filepath.Join(capDir, "doc.txt")
	f2 := filepath.Join(capDir, "midia", "movie.mp4")
	if err := os.MkdirAll(filepath.Dir(f2), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f1, []byte("hello vault"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, []byte("big fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Ignored files & dirs that must NOT be ghosted.
	ignoredFile := filepath.Join(capDir, "scratch.tmp")
	ignoredDirFile := filepath.Join(capDir, "cache", "blob.dat")
	if err := os.MkdirAll(filepath.Dir(ignoredDirFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ignoredFile, []byte("temp"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ignoredDirFile, []byte("cached"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Already-existing .mcg file must be skipped cleanly.
	existingMcg := filepath.Join(capDir, "already.iso.mcg")
	if err := ghost.Write(existingMcg, ghost.Meta{DriveFileID: "old", Hash: "oldh", Size: 99}); err != nil {
		t.Fatal(err)
	}

	mem := newMemoryDriveStorage()
	var out bytes.Buffer
	err := runGhost(context.Background(), ghostOptions{
		Target: capDir,
		StorageFactory: func(ctx context.Context) (drive.Storage, error) {
			return mem, nil
		},
		Out: &out,
	})
	if err != nil {
		t.Fatalf("runGhost directory failed: %v", err)
	}

	// .mc/ directory and its files MUST remain completely intact.
	for _, p := range []string{config.CapConfigPath(capDir), config.CapIgnorePath(capDir), config.CapStateDBPath(capDir)} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("expected %s preserved, got err=%v", p, err)
		}
	}

	// doc.txt and midia/movie.mp4 must have been replaced by .mcg stubs.
	for _, orig := range []string{f1, f2} {
		if _, err := os.Stat(orig); !os.IsNotExist(err) {
			t.Errorf("expected original %s removed after ghost", orig)
		}
		if _, err := ghost.Read(ghost.GhostPath(orig)); err != nil {
			t.Errorf("expected valid ghost stub for %s: %v", orig, err)
		}
	}

	// Ignored files must remain untouched and NOT uploaded.
	if _, err := os.Stat(ignoredFile); err != nil {
		t.Errorf("ignored file %s should remain untouched", ignoredFile)
	}
	if _, err := os.Stat(ignoredDirFile); err != nil {
		t.Errorf("ignored dir file %s should remain untouched", ignoredDirFile)
	}
	if len(mem.uploads) != 2 {
		t.Errorf("expected exactly 2 uploads, got %v", mem.uploads)
	}

	// state.db must mark both as is_ghost = 1 AND suppress both paths so the daemon won't move them to parallel/.
	st, err := store.Open(config.CapStateDBPath(capDir))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, rel := range []string{"doc.txt", "midia/movie.mp4"} {
		rec, err := st.GetFile(rel)
		if err != nil || rec == nil || !rec.IsGhost {
			t.Errorf("expected %s marked is_ghost=1 in state.db, got %+v (err=%v)", rel, rec, err)
		}
		sup, err := st.IsSuppressed(rel)
		if err != nil || !sup {
			t.Errorf("expected %s suppressed in state.db to protect from parallel/, got sup=%v err=%v", rel, sup, err)
		}
	}
}

func TestRunStatusLocalAndRemoteAndOfflineFallback(t *testing.T) {
	t.Setenv("MADCAP_CONFIG_DIR", t.TempDir())
	createTestCap(t, filepath.Join(t.TempDir(), "local1"), "local1", "dev", "cap-local1")

	mem := newMemoryDriveStorage()
	mem.remoteCaps = []drive.RemoteCap{
		{ID: "local1", FolderID: "f-local1"},
		{ID: "cloud-only", FolderID: "f-cloud"},
	}

	var out bytes.Buffer
	err := runStatus(context.Background(), statusOptions{
		StorageFactory: func(ctx context.Context) (drive.Storage, error) {
			return mem, nil
		},
		Out: &out,
	})
	if err != nil {
		t.Fatalf("runStatus failed: %v", err)
	}
	text := out.String()
	for _, want := range []string{"ORIGIN", "local1", "local", "cloud-only", "remote (not attached)"} {
		if !strings.Contains(text, want) {
			t.Errorf("status output missing %q:\n%s", want, text)
		}
	}

	// Offline / auth failure fallback: local Caps still displayed with a discreet warning.
	out.Reset()
	err = runStatus(context.Background(), statusOptions{
		StorageFactory: func(ctx context.Context) (drive.Storage, error) {
			return nil, errors.New("sem conexão")
		},
		Out: &out,
	})
	if err != nil {
		t.Fatalf("runStatus offline should not fail: %v", err)
	}
	offlineText := out.String()
	if !strings.Contains(offlineText, "local1") || !strings.Contains(offlineText, "Aviso: não foi possível consultar Caps remotos") {
		t.Errorf("unexpected offline status output:\n%s", offlineText)
	}
}

func TestRunWatchErrorsWhenDaemonNotRunningAndRendersFrame(t *testing.T) {
	missingSock := filepath.Join(t.TempDir(), "daemon.sock")
	var out bytes.Buffer
	err := runWatch(missingSock, nil, &out)
	if err == nil || !strings.Contains(err.Error(), "madcap service is not running") {
		t.Fatalf("expected 'madcap service is not running', got err=%v", err)
	}

	// Verify watchState + renderWatchFrame formatting.
	ws := newWatchState()
	ws.apply(ipc.Message{
		Type:  "snapshot",
		Queue: &ipc.QueueState{TotalFiles: 4, DoneFiles: 2, TotalBytes: 2048, DoneBytes: 1024},
		Transfers: []ipc.TransferProgress{
			{ID: "1", CapID: "work", RelPath: "video.mp4", Action: "upload", BytesSent: 512, BytesTotal: 1024, SpeedBPS: 256},
		},
		Recent: []ipc.LogEvent{
			{Timestamp: time.Now(), CapID: "work", RelPath: "notes.txt", Action: "upload", Status: "ok", Message: "sincronizado"},
		},
	})
	frame := renderWatchFrame(ws, 100, 24, false)
	for _, want := range []string{"Fila Global:", "50.0%", "2/4 arquivos", "work: video.mp4", "work: notes.txt"} {
		if !strings.Contains(frame, want) {
			t.Errorf("rendered watch frame missing %q:\n%s", want, frame)
		}
	}
}
