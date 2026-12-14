package watcher

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"madcap/internal/config"
	"madcap/internal/drive"
	"madcap/internal/ghost"
	"madcap/internal/ipc"
	"madcap/internal/store"
)

const (
	DefaultDebounce        = 2 * time.Second
	DefaultCleanupInterval = 12 * time.Hour
	DefaultWorkerCount     = 2
)

// CapRuntime holds loaded state for a single registered Cap.
type CapRuntime struct {
	Entry  config.CapEntry
	Config config.CapConfig
	Ignore *config.IgnoreMatcher
	Store  *store.Store

	mu     sync.RWMutex
	closed bool
}

// Close closes the Cap's SQLite store safely, ensuring no concurrent store access remains.
func (rt *CapRuntime) Close() error {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.closed {
		return nil
	}
	rt.closed = true
	return rt.Store.Close()
}

func (rt *CapRuntime) withStore(fn func(st *store.Store) error) (bool, error) {
	rt.mu.RLock()
	defer rt.mu.RUnlock()
	if rt.closed {
		return false, nil
	}
	return true, fn(rt.Store)
}

// Options configures the watcher daemon behavior.
type Options struct {
	Debounce        time.Duration
	CleanupInterval time.Duration
	WorkerCount     int
	SyncOnStart     bool
	Logger          *log.Logger
	IPC             *ipc.Server
}

// Daemon watches all registered Caps with a single deduplicated fsnotify instance.
type Daemon struct {
	storage drive.Storage
	opts    Options
	logger  *log.Logger

	capsMu     sync.RWMutex
	caps       map[string]*CapRuntime // keyed by clean absolute cap root path
	capEntries []config.CapEntry

	fsWatcher *fsnotify.Watcher

	watchMu     sync.Mutex
	watchedDirs map[string]struct{}

	debounceMu sync.Mutex
	timers     map[string]*time.Timer

	suppressMu    sync.Mutex
	inMemSuppress map[string]time.Time

	jobs chan string
}

// NewDaemon initializes the global watcher daemon for the provided Cap entries.
func NewDaemon(ctx context.Context, storage drive.Storage, entries []config.CapEntry, opts Options) (*Daemon, error) {
	if opts.Debounce <= 0 {
		opts.Debounce = DefaultDebounce
	}
	if opts.CleanupInterval <= 0 {
		opts.CleanupInterval = DefaultCleanupInterval
	}
	if opts.WorkerCount <= 0 {
		opts.WorkerCount = DefaultWorkerCount
	}
	logger := opts.Logger
	if logger == nil {
		logger = log.New(os.Stdout, "[madcap] ", log.LstdFlags)
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("create fsnotify watcher: %w", err)
	}

	d := &Daemon{
		storage:       storage,
		opts:          opts,
		logger:        logger,
		caps:          make(map[string]*CapRuntime),
		fsWatcher:     fsw,
		watchedDirs:   make(map[string]struct{}),
		timers:        make(map[string]*time.Timer),
		inMemSuppress: make(map[string]time.Time),
		jobs:          make(chan string, 1024),
	}

	for _, entry := range entries {
		rt, ok, err := d.initCapRuntime(ctx, entry)
		if err != nil {
			d.Close()
			return nil, err
		}
		if !ok {
			continue
		}
		d.caps[rt.Entry.Path] = rt
		d.capEntries = append(d.capEntries, rt.Entry)
	}

	return d, nil
}

func (d *Daemon) initCapRuntime(ctx context.Context, entry config.CapEntry) (*CapRuntime, bool, error) {
	absRoot, err := filepath.Abs(entry.Path)
	if err != nil {
		d.logger.Printf("ignorando cap %q (%s): %v", entry.ID, entry.Path, err)
		return nil, false, nil
	}
	absRoot = filepath.Clean(absRoot)
	if info, err := os.Stat(absRoot); err != nil || !info.IsDir() {
		d.logger.Printf("cap %q em %s não encontrado, ignorando", entry.ID, absRoot)
		return nil, false, nil
	}

	cfg, err := config.LoadCapConfig(absRoot)
	if err != nil {
		d.logger.Printf("erro ao carregar config do cap %q em %s: %v", entry.ID, absRoot, err)
		return nil, false, nil
	}
	if d.storage != nil && (cfg.DriveLiveFolderID == "" || cfg.DriveParallelFolderID == "") {
		folders, err := d.storage.EnsureCapFolders(ctx, cfg.ID)
		if err != nil {
			return nil, false, fmt.Errorf("garantir pastas no Drive para cap %q: %w", cfg.ID, err)
		}
		cfg.DriveCapFolderID = folders.CapID
		cfg.DriveLiveFolderID = folders.LiveID
		cfg.DriveParallelFolderID = folders.ParallelID
		_ = config.SaveCapConfig(absRoot, cfg)
	}

	matcher, err := config.LoadIgnoreFile(absRoot)
	if err != nil {
		return nil, false, fmt.Errorf("carregar .mc/ignore de %s: %w", absRoot, err)
	}
	st, err := store.Open(config.CapStateDBPath(absRoot))
	if err != nil {
		return nil, false, fmt.Errorf("abrir state.db de %s: %w", absRoot, err)
	}

	entry.Path = absRoot
	return &CapRuntime{
		Entry:  entry,
		Config: cfg,
		Ignore: matcher,
		Store:  st,
	}, true, nil
}

// ReloadCaps reconciles watched Caps against an updated caps.toml list without restarting the daemon.
// Removed Caps have their watches detached, pending timers canceled, and SQLite stores closed cleanly.
func (d *Daemon) ReloadCaps(ctx context.Context, entries []config.CapEntry) error {
	desired := make(map[string]config.CapEntry, len(entries))
	order := make([]string, 0, len(entries))
	for _, entry := range entries {
		absRoot, err := filepath.Abs(entry.Path)
		if err != nil {
			d.logger.Printf("reload: ignorando cap %q (%s): %v", entry.ID, entry.Path, err)
			continue
		}
		absRoot = filepath.Clean(absRoot)
		entry.Path = absRoot
		if _, dup := desired[absRoot]; !dup {
			order = append(order, absRoot)
		}
		desired[absRoot] = entry
	}

	d.capsMu.RLock()
	existing := make(map[string]*CapRuntime, len(d.caps))
	for k, v := range d.caps {
		existing[k] = v
	}
	d.capsMu.RUnlock()

	newCaps := make(map[string]*CapRuntime, len(desired))
	newEntries := make([]config.CapEntry, 0, len(desired))
	var added []config.CapEntry
	var removed []*CapRuntime

	for _, root := range order {
		entry := desired[root]
		if cur, ok := existing[root]; ok && cur.Entry.ID == entry.ID {
			newCaps[root] = cur
			newEntries = append(newEntries, cur.Entry)
			continue
		}
		rt, ok, err := d.initCapRuntime(ctx, entry)
		if err != nil {
			d.logger.Printf("reload: erro inicializando cap %q (%s): %v", entry.ID, root, err)
			continue
		}
		if !ok {
			continue
		}
		newCaps[root] = rt
		newEntries = append(newEntries, rt.Entry)
		added = append(added, rt.Entry)
	}

	for root, cur := range existing {
		if kept, ok := newCaps[root]; !ok || kept != cur {
			removed = append(removed, cur)
		}
	}

	d.capsMu.Lock()
	d.caps = newCaps
	d.capEntries = newEntries
	d.capsMu.Unlock()

	// Cancel pending debounce timers for paths no longer covered by any active Cap.
	d.debounceMu.Lock()
	for p, t := range d.timers {
		if _, _, ok := d.resolveCapRuntime(p); !ok {
			t.Stop()
			delete(d.timers, p)
		}
	}
	d.debounceMu.Unlock()

	// Remove fsnotify watches for directories no longer covered by any remaining Cap.
	d.watchMu.Lock()
	for dir := range d.watchedDirs {
		if _, _, ok := d.resolveCapRuntime(dir); !ok {
			_ = d.fsWatcher.Remove(dir)
			delete(d.watchedDirs, dir)
		}
	}
	d.watchMu.Unlock()

	// Close SQLite stores of removed Caps so .mc/ can be deleted cleanly without errors or recreation.
	for _, rt := range removed {
		if err := rt.Close(); err != nil {
			d.logger.Printf("reload: erro ao fechar store do cap %q: %v", rt.Entry.ID, err)
		} else {
			d.logger.Printf("reload: cap %q (%s) desvinculado e encerrado", rt.Entry.ID, rt.Entry.Path)
		}
	}

	// Register watches for any newly added Caps.
	for _, entry := range added {
		if _, err := d.addDirRecursive(entry.Path, false); err != nil {
			d.logger.Printf("reload: aviso ao registrar watch em %s: %v", entry.Path, err)
		}
	}

	d.logger.Printf("reload concluído: monitorando %d cap(s) em %d diretório(s) físico(s) único(s)",
		len(newEntries), d.WatchedDirCount())
	if d.opts.IPC != nil {
		d.opts.IPC.RecordEvent(ipc.LogEvent{
			Action:  "reload",
			Status:  "info",
			Message: fmt.Sprintf("reload: %d cap(s), %d diretório(s) monitorado(s)", len(newEntries), d.WatchedDirCount()),
		})
	}
	return nil
}

// ActiveCapCount returns the number of currently loaded Caps.
func (d *Daemon) ActiveCapCount() int {
	d.capsMu.RLock()
	defer d.capsMu.RUnlock()
	return len(d.capEntries)
}

// Close stops timers, closes the fsnotify watcher, and closes all Cap SQLite stores.
func (d *Daemon) Close() error {
	d.debounceMu.Lock()
	for k, t := range d.timers {
		t.Stop()
		delete(d.timers, k)
	}
	d.debounceMu.Unlock()

	var errs []error
	if d.fsWatcher != nil {
		if err := d.fsWatcher.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	for _, rt := range d.snapshotRuntimes() {
		if err := rt.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (d *Daemon) snapshotRuntimes() []*CapRuntime {
	d.capsMu.RLock()
	defer d.capsMu.RUnlock()
	list := make([]*CapRuntime, 0, len(d.caps))
	for _, rt := range d.caps {
		list = append(list, rt)
	}
	return list
}

// Suppress temporarily suppresses watcher reactions for an internal operation on absPath.
func (d *Daemon) Suppress(absPath string, ttl time.Duration) {
	clean := filepath.Clean(absPath)
	now := time.Now()
	d.suppressMu.Lock()
	for k, exp := range d.inMemSuppress {
		if !now.Before(exp) {
			delete(d.inMemSuppress, k)
		}
	}
	d.inMemSuppress[clean] = now.Add(ttl)
	d.suppressMu.Unlock()
}

// WatchedDirCount returns the number of unique physical directories currently watched.
func (d *Daemon) WatchedDirCount() int {
	d.watchMu.Lock()
	defer d.watchMu.Unlock()
	return len(d.watchedDirs)
}

// Run starts initial cleanup, registers watches for all Caps, and processes events until ctx is canceled.
func (d *Daemon) Run(ctx context.Context) error {
	d.capsMu.RLock()
	initialEntries := append([]config.CapEntry(nil), d.capEntries...)
	d.capsMu.RUnlock()

	if len(initialEntries) == 0 {
		return errors.New("nenhum Cap registrado para monitorar (execute 'madcap init <id>' primeiro)")
	}

	// 1. Clean expired items from parallel/ on startup.
	d.runParallelCleanup(ctx)

	// 2. Recursively register watches for every Cap without duplicating physical directories.
	var initialFiles []string
	for _, entry := range initialEntries {
		files, err := d.addDirRecursive(entry.Path, d.opts.SyncOnStart)
		if err != nil {
			d.logger.Printf("aviso ao registrar watch em %s: %v", entry.Path, err)
		}
		initialFiles = append(initialFiles, files...)
	}

	d.logger.Printf("monitorando %d cap(s) em %d diretório(s) físico(s) único(s)",
		len(initialEntries), d.WatchedDirCount())

	// 3. Start worker goroutines.
	var wg sync.WaitGroup
	for i := 0; i < d.opts.WorkerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case absPath := <-d.jobs:
					d.processPath(ctx, absPath)
				}
			}
		}()
	}

	// 4. Optional initial scan to sync files created/modified while daemon was offline.
	if d.opts.SyncOnStart && len(initialFiles) > 0 {
		filesToSync := initialFiles
		initialFiles = nil
		go func(files []string) {
			for _, f := range files {
				select {
				case <-ctx.Done():
					return
				case d.jobs <- f:
				}
			}
			runtime.GC()
			debug.FreeOSMemory()
		}(filesToSync)
	} else {
		initialFiles = nil
		runtime.GC()
		debug.FreeOSMemory()
	}

	// 5. Periodic cleanup ticker for expired parallel/ files.
	cleanupTicker := time.NewTicker(d.opts.CleanupInterval)
	defer cleanupTicker.Stop()

	// 6. Main fsnotify event loop.
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return nil
		case <-cleanupTicker.C:
			go d.runParallelCleanup(ctx)
		case ev, ok := <-d.fsWatcher.Events:
			if !ok {
				wg.Wait()
				return nil
			}
			d.handleEvent(ev)
		case err, ok := <-d.fsWatcher.Errors:
			if !ok {
				wg.Wait()
				return nil
			}
			d.logger.Printf("erro no watcher: %v", err)
		}
	}
}

func (d *Daemon) runParallelCleanup(ctx context.Context) {
	if d.storage == nil {
		return
	}
	now := time.Now().UTC()
	for _, rt := range d.snapshotRuntimes() {
		if rt.Config.DriveParallelFolderID == "" {
			continue
		}
		deleted, err := d.storage.CleanupExpiredParallel(ctx, rt.Config.DriveParallelFolderID, now)
		if err != nil {
			d.logger.Printf("erro na limpeza de parallel/ do cap %q: %v", rt.Config.ID, err)
			continue
		}
		if deleted > 0 {
			d.logger.Printf("limpeza parallel/ cap %q: %d arquivo(s) vencido(s) removido(s)", rt.Config.ID, deleted)
		}
	}
}

func (d *Daemon) resolveCapRuntime(absPath string) (*CapRuntime, string, bool) {
	d.capsMu.RLock()
	defer d.capsMu.RUnlock()
	entry, relPath, err := config.ResolveCap(absPath, d.capEntries)
	if err != nil {
		return nil, "", false
	}
	rt, ok := d.caps[filepath.Clean(entry.Path)]
	if !ok {
		return nil, "", false
	}
	return rt, relPath, true
}

// addDirRecursive walks root, adding each non-ignored physical directory at most once to fsnotify.
// If collectFiles is true, returns non-ignored regular non-ghost files discovered during the walk.
func (d *Daemon) addDirRecursive(root string, collectFiles bool) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(p string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		cleanPath := filepath.Clean(p)
		rt, relPath, ok := d.resolveCapRuntime(cleanPath)
		if !ok {
			return nil
		}

		if entry.IsDir() {
			if relPath != "." && rt.Ignore.Match(relPath, true) {
				return filepath.SkipDir
			}
			d.watchMu.Lock()
			if _, exists := d.watchedDirs[cleanPath]; exists {
				d.watchMu.Unlock()
				return filepath.SkipDir
			}
			if err := d.fsWatcher.Add(cleanPath); err != nil {
				d.watchMu.Unlock()
				d.logger.Printf("aviso: não foi possível adicionar watch em %s: %v", cleanPath, err)
				return nil
			}
			d.watchedDirs[cleanPath] = struct{}{}
			d.watchMu.Unlock()
			return nil
		}

		if collectFiles && entry.Type().IsRegular() {
			if ghost.IsGhostPath(cleanPath) {
				return nil
			}
			if !rt.Ignore.Match(relPath, false) {
				files = append(files, cleanPath)
			}
		}
		return nil
	})
	return files, err
}

func (d *Daemon) untrackWatchedDir(absPath string) {
	clean := filepath.Clean(absPath)
	prefix := clean + string(filepath.Separator)
	d.watchMu.Lock()
	defer d.watchMu.Unlock()
	for dir := range d.watchedDirs {
		if dir == clean || strings.HasPrefix(dir, prefix) {
			_ = d.fsWatcher.Remove(dir)
			delete(d.watchedDirs, dir)
		}
	}
}

func (d *Daemon) handleEvent(ev fsnotify.Event) {
	if ev.Op == fsnotify.Chmod {
		return
	}
	absPath := filepath.Clean(ev.Name)
	rt, relPath, ok := d.resolveCapRuntime(absPath)
	if !ok || relPath == "." || relPath == "" {
		return
	}

	// Never react to .mc/ internal directory or temporary staging files.
	if relPath == config.MetaDirName || strings.HasPrefix(relPath, config.MetaDirName+"/") {
		return
	}
	if strings.HasPrefix(filepath.Base(absPath), ".mc.tmp.") {
		return
	}

	// Ghost stub files (.mcg) are local pointers, not uploaded to live/.
	if ghost.IsGhostPath(absPath) {
		return
	}

	if d.isSuppressed(rt, absPath, relPath) {
		return
	}

	// If a new directory was created, watch it recursively and schedule any files inside it.
	if ev.Has(fsnotify.Create) {
		if info, err := os.Stat(absPath); err == nil && info.IsDir() {
			if rt.Ignore.Match(relPath, true) {
				return
			}
			newFiles, err := d.addDirRecursive(absPath, true)
			if err != nil {
				d.logger.Printf("erro ao registrar novo diretório %s: %v", absPath, err)
			}
			for _, f := range newFiles {
				d.scheduleDebounce(f)
			}
			return
		}
	}

	if ev.Has(fsnotify.Remove) || ev.Has(fsnotify.Rename) {
		d.untrackWatchedDir(absPath)
	}

	if rt.Ignore.Match(relPath, false) {
		return
	}

	opName := "sync"
	if ev.Has(fsnotify.Remove) || ev.Has(fsnotify.Rename) {
		opName = "delete"
	}
	ok, _ = rt.withStore(func(st *store.Store) error {
		return st.SetPending(relPath, opName, "")
	})
	if !ok {
		return
	}
	d.scheduleDebounce(absPath)
}

func (d *Daemon) scheduleDebounce(absPath string) {
	d.debounceMu.Lock()
	defer d.debounceMu.Unlock()

	if existing, ok := d.timers[absPath]; ok {
		existing.Stop()
	}
	d.timers[absPath] = time.AfterFunc(d.opts.Debounce, func() {
		d.debounceMu.Lock()
		delete(d.timers, absPath)
		d.debounceMu.Unlock()

		select {
		case d.jobs <- absPath:
		default:
			d.logger.Printf("fila de jobs cheia, descartando evento para %s", absPath)
		}
	})
}

func (d *Daemon) isSuppressed(rt *CapRuntime, absPath, relPath string) bool {
	now := time.Now()
	d.suppressMu.Lock()
	if exp, ok := d.inMemSuppress[absPath]; ok {
		if now.Before(exp) {
			d.suppressMu.Unlock()
			return true
		}
		delete(d.inMemSuppress, absPath)
	}
	d.suppressMu.Unlock()

	var suppressed bool
	_, err := rt.withStore(func(st *store.Store) error {
		var sErr error
		suppressed, sErr = st.IsSuppressed(relPath)
		return sErr
	})
	if err == nil && suppressed {
		return true
	}
	return false
}

func (d *Daemon) processPath(ctx context.Context, absPath string) {
	rt, relPath, ok := d.resolveCapRuntime(absPath)
	if !ok || relPath == "." || relPath == "" {
		return
	}
	clearPending := func() {
		_, _ = rt.withStore(func(st *store.Store) error {
			return st.ClearPending(relPath)
		})
	}
	if ghost.IsGhostPath(absPath) {
		clearPending()
		return
	}
	if d.isSuppressed(rt, absPath, relPath) {
		clearPending()
		return
	}

	info, err := os.Stat(absPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			d.handleLocalRemoval(ctx, rt, absPath, relPath)
			return
		}
		d.logger.Printf("erro stat %s: %v", absPath, err)
		return
	}

	if info.IsDir() {
		clearPending()
		return
	}
	if !info.Mode().IsRegular() {
		clearPending()
		return
	}
	if rt.Ignore.Match(relPath, false) {
		clearPending()
		return
	}

	d.handleLocalUpsert(ctx, rt, absPath, relPath, info)
}

func (d *Daemon) handleLocalUpsert(ctx context.Context, rt *CapRuntime, absPath, relPath string, info os.FileInfo) {
	mtime := info.ModTime().UnixNano()
	size := info.Size()

	var rec *store.FileRecord
	open, err := rt.withStore(func(st *store.Store) error {
		var gErr error
		rec, gErr = st.GetFile(relPath)
		return gErr
	})
	if !open {
		return
	}
	if err != nil {
		d.logger.Printf("[%s] erro lendo state.db para %s: %v", rt.Config.ID, relPath, err)
		return
	}

	// Fast path: unchanged size & mtime.
	if rec != nil && !rec.IsGhost && rec.Size == size && rec.Mtime == mtime {
		_, _ = rt.withStore(func(st *store.Store) error { return st.ClearPending(relPath) })
		return
	}

	hash, hashedSize, err := store.HashFile(absPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			d.handleLocalRemoval(ctx, rt, absPath, relPath)
			return
		}
		_, _ = rt.withStore(func(st *store.Store) error { return st.SetPending(relPath, "upload", err.Error()) })
		d.logger.Printf("[%s] erro calculando BLAKE3 de %s: %v", rt.Config.ID, relPath, err)
		return
	}

	// Content identical, only mtime changed.
	if rec != nil && !rec.IsGhost && rec.Blake3Hash == hash && rec.Size == hashedSize {
		rec.Mtime = mtime
		rec.UpdatedAt = time.Now().Unix()
		_, _ = rt.withStore(func(st *store.Store) error {
			_ = st.UpsertFile(*rec)
			return st.ClearPending(relPath)
		})
		return
	}

	existingID := ""
	if rec != nil {
		existingID = rec.DriveFileID
	}

	transferID := ""
	uploadCtx := ctx
	if d.opts.IPC != nil {
		transferID = d.opts.IPC.StartTransfer(rt.Config.ID, relPath, "upload", hashedSize)
		uploadCtx = drive.WithTransferProgress(ctx, func(done, total int64) {
			d.opts.IPC.UpdateTransfer(transferID, done, total)
		})
	}

	driveFileID, err := d.storage.UploadFile(
		uploadCtx,
		rt.Config.ID,
		rt.Config.DriveLiveFolderID,
		existingID,
		relPath,
		absPath,
		hash,
	)
	if err != nil {
		if transferID != "" {
			d.opts.IPC.FinishTransfer(transferID, "error", err.Error())
		}
		_, _ = rt.withStore(func(st *store.Store) error { return st.SetPending(relPath, "upload", err.Error()) })
		d.logger.Printf("[%s] falha no upload de %s: %v", rt.Config.ID, relPath, err)
		return
	}
	if transferID != "" {
		d.opts.IPC.FinishTransfer(transferID, "ok", fmt.Sprintf("sincronizado (%d bytes)", hashedSize))
	}

	newRec := store.FileRecord{
		RelPath:     relPath,
		Blake3Hash:  hash,
		Size:        hashedSize,
		Mtime:       mtime,
		DriveFileID: driveFileID,
		IsGhost:     false,
		UpdatedAt:   time.Now().Unix(),
	}
	open, err = rt.withStore(func(st *store.Store) error {
		if uErr := st.UpsertFile(newRec); uErr != nil {
			return uErr
		}
		_ = st.ClearPending(relPath)
		return nil
	})
	if !open {
		return
	}
	if err != nil {
		d.logger.Printf("[%s] erro salvando estado de %s: %v", rt.Config.ID, relPath, err)
		return
	}
	d.logger.Printf("[%s] sincronizado: %s (%d bytes, id=%s)", rt.Config.ID, relPath, hashedSize, driveFileID)
}

func (d *Daemon) handleLocalRemoval(ctx context.Context, rt *CapRuntime, absPath, relPath string) {
	// If a .mcg ghost stub exists for this file, it was converted to ghost, not deleted.
	if _, err := os.Stat(ghost.GhostPath(absPath)); err == nil {
		_, _ = rt.withStore(func(st *store.Store) error { return st.ClearPending(relPath) })
		return
	}

	var rec *store.FileRecord
	open, err := rt.withStore(func(st *store.Store) error {
		var gErr error
		rec, gErr = st.GetFile(relPath)
		return gErr
	})
	if !open {
		return
	}
	if err != nil {
		d.logger.Printf("[%s] erro lendo state.db na remoção de %s: %v", rt.Config.ID, relPath, err)
		return
	}
	if rec == nil || rec.IsGhost {
		_, _ = rt.withStore(func(st *store.Store) error { return st.ClearPending(relPath) })
		return
	}

	transferID := ""
	if d.opts.IPC != nil {
		transferID = d.opts.IPC.StartTransfer(rt.Config.ID, relPath, "parallel", rec.Size)
	}

	if err := d.storage.MoveToParallel(
		ctx,
		rec.DriveFileID,
		rt.Config.DriveParallelFolderID,
		relPath,
		rt.Config.ParallelTTLDays,
	); err != nil {
		if transferID != "" {
			d.opts.IPC.FinishTransfer(transferID, "error", err.Error())
		}
		_, _ = rt.withStore(func(st *store.Store) error { return st.SetPending(relPath, "delete", err.Error()) })
		d.logger.Printf("[%s] falha ao mover %s para parallel/: %v", rt.Config.ID, relPath, err)
		return
	}
	if transferID != "" {
		d.opts.IPC.FinishTransfer(transferID, "ok", fmt.Sprintf("movido para parallel/ (%dd TTL)", rt.Config.ParallelTTLDays))
	}

	open, err = rt.withStore(func(st *store.Store) error {
		if dErr := st.DeleteFile(relPath); dErr != nil {
			return dErr
		}
		_ = st.ClearPending(relPath)
		return nil
	})
	if !open {
		return
	}
	if err != nil {
		d.logger.Printf("[%s] erro removendo %s do state.db: %v", rt.Config.ID, relPath, err)
		return
	}
	d.logger.Printf("[%s] movido para parallel/ (%dd TTL): %s", rt.Config.ID, rt.Config.ParallelTTLDays, relPath)
}
