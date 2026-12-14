package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/drive"
	"madcap/internal/ghost"
	"madcap/internal/store"
)

const unverifiedGhostHash = "unverified"

var fetchHere bool

func init() {
	fetchCmd.Flags().BoolVar(&fetchHere, "here", false, "Ao baixar um Cap remoto em modo ghost, usa o diretório atual em vez de criar ./<cap-id>")
	rootCmd.AddCommand(fetchCmd)
}

var fetchCmd = &cobra.Command{
	Use:   "fetch <alvo>",
	Short: "Baixa um arquivo .mcg, restaura .mcg recursivamente em um diretório ou anexa um Cap remoto em modo ghost",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return runFetch(context.Background(), fetchOptions{
			Target: args[0],
			Here:   fetchHere,
			StorageFactory: func(ctx context.Context) (drive.Storage, error) {
				return newDriveClient(ctx)
			},
			NotifyDaemon: notifyRunningDaemonReload,
			Out:          cmd.OutOrStdout(),
		})
	},
}

type fetchTargetKind int

const (
	fetchTargetGhostFile fetchTargetKind = iota
	fetchTargetDir
	fetchTargetRemoteCap
)

type fetchOptions struct {
	Target         string
	Here           bool
	WorkDir        string // defaults to os.Getwd()
	StorageFactory func(ctx context.Context) (drive.Storage, error)
	NotifyDaemon   func() (pid int, reloaded bool, warn string)
	Out            io.Writer
}

// classifyFetchTarget decides whether target refers to a local .mcg file, a local directory,
// or a remote <cap-id>.
func classifyFetchTarget(target string, here bool, workDir string) (fetchTargetKind, string, error) {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return 0, "", fmt.Errorf("informe um alvo válido (.mcg, diretório ou <cap-id> remoto)")
	}

	if here {
		if strings.ContainsAny(trimmed, `/\`) || trimmed == "." || trimmed == ".." {
			return 0, "", fmt.Errorf("--here exige um <cap-id> remoto válido (recebido: %q)", trimmed)
		}
		return fetchTargetRemoteCap, trimmed, nil
	}

	absArg := trimmed
	if !filepath.IsAbs(absArg) {
		if workDir == "" {
			var err error
			workDir, err = os.Getwd()
			if err != nil {
				return 0, "", err
			}
		}
		absArg = filepath.Join(workDir, trimmed)
	}
	absArg = filepath.Clean(absArg)

	if info, err := os.Stat(absArg); err == nil {
		if info.IsDir() {
			return fetchTargetDir, absArg, nil
		}
		if ghost.IsGhostPath(absArg) {
			return fetchTargetGhostFile, absArg, nil
		}
		candidate := ghost.GhostPath(absArg)
		if cInfo, cErr := os.Stat(candidate); cErr == nil && !cInfo.IsDir() {
			return fetchTargetGhostFile, candidate, nil
		}
		return 0, "", fmt.Errorf("%s já existe como arquivo local e não é um stub .mcg", absArg)
	}

	if ghost.IsGhostPath(absArg) {
		return 0, "", fmt.Errorf("arquivo ghost não encontrado: %s", absArg)
	}

	candidate := ghost.GhostPath(absArg)
	if cInfo, err := os.Stat(candidate); err == nil && !cInfo.IsDir() {
		return fetchTargetGhostFile, candidate, nil
	}

	if !strings.ContainsAny(trimmed, `/\`) && trimmed != "." && trimmed != ".." {
		return fetchTargetRemoteCap, trimmed, nil
	}
	return 0, "", fmt.Errorf("alvo não encontrado localmente: %s", target)
}

func runFetch(ctx context.Context, opts fetchOptions) error {
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}
	workDir := opts.WorkDir
	if workDir == "" {
		var err error
		workDir, err = os.Getwd()
		if err != nil {
			return err
		}
	}

	kind, resolved, err := classifyFetchTarget(opts.Target, opts.Here, workDir)
	if err != nil {
		return err
	}

	if opts.StorageFactory == nil {
		return fmt.Errorf("cliente Google Drive indisponível")
	}

	switch kind {
	case fetchTargetGhostFile:
		return runFetchSingleFile(ctx, resolved, opts.StorageFactory, out)
	case fetchTargetDir:
		return runFetchDirectory(ctx, resolved, opts.StorageFactory, out)
	case fetchTargetRemoteCap:
		return runFetchRemoteCap(ctx, resolved, workDir, opts.Here, opts.StorageFactory, opts.NotifyDaemon, out)
	default:
		return fmt.Errorf("alvo desconhecido: %s", opts.Target)
	}
}

func runFetchSingleFile(ctx context.Context, mcgPath string, storageFactory func(context.Context) (drive.Storage, error), out io.Writer) error {
	origPath := ghost.OriginalPath(mcgPath)
	capRoot, _, relPath, err := resolveCapForPath(origPath)
	if err != nil {
		return err
	}

	storage, err := storageFactory(ctx)
	if err != nil {
		return err
	}

	st, err := store.Open(config.CapStateDBPath(capRoot))
	if err != nil {
		return err
	}
	defer st.Close()

	gotSize, err := materializeGhostFile(ctx, storage, st, relPath, mcgPath, out, "")
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "Arquivo restaurado: %s (%s, BLAKE3 validado)\n", origPath, formatBytes(gotSize))
	return nil
}

func runFetchDirectory(ctx context.Context, absDir string, storageFactory func(context.Context) (drive.Storage, error), out io.Writer) error {
	capRoot, capCfg, _, err := resolveCapForPath(absDir)
	if err != nil {
		return err
	}

	matcher, err := config.LoadIgnoreFile(capRoot)
	if err != nil {
		return fmt.Errorf("carregar .mc/ignore: %w", err)
	}
	reg, _ := config.LoadCapsRegistry()

	type ghostItem struct {
		mcgPath string
		relPath string
	}
	var items []ghostItem

	walkErr := filepath.WalkDir(absDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		cleanP := filepath.Clean(p)
		if d.IsDir() {
			if d.Name() == config.MetaDirName {
				return filepath.SkipDir
			}
			if cleanP != capRoot {
				if len(reg.Caps) > 0 {
					if resolved, _, rErr := config.ResolveCap(cleanP, reg.Caps); rErr == nil && resolved.ID != capCfg.ID {
						return filepath.SkipDir
					}
				}
				relDir, rErr := filepath.Rel(capRoot, cleanP)
				if rErr == nil && relDir != "." && matcher.Match(filepath.ToSlash(relDir), true) {
					return filepath.SkipDir
				}
			}
			return nil
		}

		if !d.Type().IsRegular() || !ghost.IsGhostPath(cleanP) {
			return nil
		}
		origPath := ghost.OriginalPath(cleanP)
		relOrig, rErr := filepath.Rel(capRoot, origPath)
		if rErr != nil {
			return nil
		}
		relSlash := filepath.ToSlash(relOrig)
		if matcher.Match(relSlash, false) {
			return nil
		}
		items = append(items, ghostItem{
			mcgPath: cleanP,
			relPath: relSlash,
		})
		return nil
	})
	if walkErr != nil {
		return walkErr
	}

	sort.Slice(items, func(i, j int) bool {
		return items[i].relPath < items[j].relPath
	})

	if len(items) == 0 {
		_, _ = fmt.Fprintf(out, "Nenhum arquivo ghost (.mcg) encontrado em %s.\n", absDir)
		return nil
	}

	storage, err := storageFactory(ctx)
	if err != nil {
		return err
	}

	st, err := store.Open(config.CapStateDBPath(capRoot))
	if err != nil {
		return err
	}
	defer st.Close()

	var totalBytes int64
	for i, item := range items {
		prefix := fmt.Sprintf("[%d/%d]", i+1, len(items))
		sz, err := materializeGhostFile(ctx, storage, st, item.relPath, item.mcgPath, out, prefix)
		if err != nil {
			return fmt.Errorf("%s falha ao baixar %s: %w", prefix, item.relPath, err)
		}
		totalBytes += sz
	}

	_, _ = fmt.Fprintf(out, "Concluído: %d arquivo(s) restaurado(s) (%s).\n", len(items), formatBytes(totalBytes))
	return nil
}

func materializeGhostFile(
	ctx context.Context,
	storage drive.Storage,
	st *store.Store,
	relPath, mcgPath string,
	out io.Writer,
	progressPrefix string,
) (int64, error) {
	meta, err := ghost.Read(mcgPath)
	if err != nil {
		return 0, err
	}
	origPath := ghost.OriginalPath(mcgPath)

	tmpFile, err := os.CreateTemp(filepath.Dir(origPath), ".mc.tmp.*")
	if err != nil {
		return 0, fmt.Errorf("criar arquivo temporário: %w", err)
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer os.Remove(tmpPath)

	if progressPrefix != "" {
		_, _ = fmt.Fprintf(out, "%s baixando %s\n", progressPrefix, relPath)
	} else {
		_, _ = fmt.Fprintf(out, "Baixando %s do Google Drive (id=%s)...\n", relPath, meta.DriveFileID)
	}

	if err := storage.DownloadFile(ctx, meta.DriveFileID, tmpPath); err != nil {
		return 0, err
	}

	gotHash, gotSize, err := store.HashFile(tmpPath)
	if err != nil {
		return 0, err
	}
	if meta.Hash != unverifiedGhostHash && gotHash != meta.Hash {
		return 0, fmt.Errorf("falha na verificação BLAKE3: esperado %s, obtido %s", meta.Hash, gotHash)
	}

	// Suppress watcher loop before placing the materialized file on disk.
	_ = st.SuppressPath(relPath, 15*time.Second)

	if err := os.Rename(tmpPath, origPath); err != nil {
		return 0, fmt.Errorf("restaurar arquivo %s: %w", origPath, err)
	}
	if err := os.Remove(mcgPath); err != nil {
		return 0, fmt.Errorf("remover stub %s: %w", mcgPath, err)
	}

	info, err := os.Stat(origPath)
	mtime := time.Now().UnixNano()
	if err == nil {
		mtime = info.ModTime().UnixNano()
	}

	if err := st.UpsertFile(store.FileRecord{
		RelPath:     relPath,
		Blake3Hash:  gotHash,
		Size:        gotSize,
		Mtime:       mtime,
		DriveFileID: meta.DriveFileID,
		IsGhost:     false,
		UpdatedAt:   time.Now().Unix(),
	}); err != nil {
		return 0, fmt.Errorf("atualizar state.db: %w", err)
	}
	_ = st.ClearPending(relPath)
	return gotSize, nil
}

func runFetchRemoteCap(
	ctx context.Context,
	capID, workDir string,
	here bool,
	storageFactory func(context.Context) (drive.Storage, error),
	notifyDaemon func() (int, bool, string),
	out io.Writer,
) error {
	reg, err := config.LoadCapsRegistry()
	if err != nil {
		return err
	}
	if existing, ok := config.FindCapByID(capID, reg.Caps); ok {
		return fmt.Errorf("cap %q já está registrado localmente em %s", capID, existing.Path)
	}

	destDir := workDir
	if !here {
		destDir = filepath.Join(workDir, capID)
	}
	destDir, err = filepath.Abs(destDir)
	if err != nil {
		return err
	}
	destDir = filepath.Clean(destDir)

	if _, err := os.Stat(config.CapConfigPath(destDir)); err == nil {
		return fmt.Errorf("diretório %s já contém um Cap inicializado (.mc/config.toml)", destDir)
	}

	storage, err := storageFactory(ctx)
	if err != nil {
		return fmt.Errorf("conectar ao Google Drive: %w", err)
	}

	folders, err := storage.FindCapFolders(ctx, capID)
	if err != nil {
		return fmt.Errorf("consultar Cap remoto %q no Google Drive: %w", capID, err)
	}
	if folders == nil {
		return fmt.Errorf("cap remoto %q não encontrado em madcap/%s/live/ no Google Drive", capID, capID)
	}

	liveFiles, err := storage.ListLiveFiles(ctx, folders.LiveID)
	if err != nil {
		return fmt.Errorf("listar arquivos de madcap/%s/live/: %w", capID, err)
	}

	// Proteção pull-first: cria diretório, .mc/, todos os .mcg e popula state.db (is_ghost = 1)
	// ANTES de registrar em caps.toml ou sinalizar o daemon.
	if err := os.MkdirAll(config.MetaDir(destDir), 0o755); err != nil {
		return fmt.Errorf("criar diretório %s: %w", config.MetaDir(destDir), err)
	}

	cfg, err := config.DefaultCapConfig(capID, "user")
	if err != nil {
		return err
	}
	cfg.DriveCapFolderID = folders.CapID
	cfg.DriveLiveFolderID = folders.LiveID
	cfg.DriveParallelFolderID = folders.ParallelID

	if err := config.SaveCapConfig(destDir, cfg); err != nil {
		return err
	}

	ignorePath := config.CapIgnorePath(destDir)
	if _, err := os.Stat(ignorePath); os.IsNotExist(err) {
		if err := os.WriteFile(ignorePath, []byte(config.DefaultIgnoreContent(cfg.Profile)), 0o644); err != nil {
			return fmt.Errorf("criar .mc/ignore: %w", err)
		}
	}

	st, err := store.Open(config.CapStateDBPath(destDir))
	if err != nil {
		return fmt.Errorf("inicializar .mc/state.db: %w", err)
	}

	createdCount := 0
	var totalRemoteBytes int64
	for i, rf := range liveFiles {
		cleanRel := path.Clean(strings.TrimLeft(filepath.ToSlash(rf.RelPath), "/"))
		if cleanRel == "" || cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, "../") {
			continue
		}
		origPath := filepath.Join(destDir, filepath.FromSlash(cleanRel))
		mcgPath := ghost.GhostPath(origPath)

		hashVal := strings.TrimSpace(rf.Hash)
		if hashVal == "" {
			hashVal = unverifiedGhostHash
		}
		sizeVal := rf.Size
		if sizeVal < 0 {
			sizeVal = 0
		}

		_, _ = fmt.Fprintf(out, "[%d/%d] criando ghost %s.mcg\n", i+1, len(liveFiles), cleanRel)
		if err := ghost.Write(mcgPath, ghost.Meta{
			DriveFileID: rf.FileID,
			Hash:        hashVal,
			Size:        sizeVal,
		}); err != nil {
			_ = st.Close()
			return fmt.Errorf("escrever ghost %s: %w", mcgPath, err)
		}

		if err := st.UpsertFile(store.FileRecord{
			RelPath:     cleanRel,
			Blake3Hash:  hashVal,
			Size:        sizeVal,
			Mtime:       rf.Mtime,
			DriveFileID: rf.FileID,
			IsGhost:     true,
			UpdatedAt:   time.Now().Unix(),
		}); err != nil {
			_ = st.Close()
			return fmt.Errorf("gravar estado de %s no state.db: %w", cleanRel, err)
		}
		_ = st.SuppressPath(cleanRel, 15*time.Second)
		createdCount++
		totalRemoteBytes += sizeVal
	}

	if err := st.Close(); err != nil {
		return fmt.Errorf("fechar state.db: %w", err)
	}

	// Somente agora o Cap é registrado globalmente e exposto ao daemon.
	if err := config.RegisterCap(config.CapEntry{
		ID:      capID,
		Path:    destDir,
		Profile: cfg.Profile,
	}); err != nil {
		return fmt.Errorf("registrar Cap %q em caps.toml: %w", capID, err)
	}

	var daemonPID int
	var daemonReloaded bool
	var daemonWarn string
	if notifyDaemon != nil {
		daemonPID, daemonReloaded, daemonWarn = notifyDaemon()
	}

	_, _ = fmt.Fprintf(out, "Cap remoto %q anexado em %s em modo ghost (%d arquivo(s), %s no Drive).\n",
		capID, destDir, createdCount, formatBytes(totalRemoteBytes))
	if daemonReloaded {
		_, _ = fmt.Fprintf(out, "  - Daemon (PID %d) recarregado automaticamente (SIGHUP)\n", daemonPID)
	} else if daemonWarn != "" {
		_, _ = fmt.Fprintf(out, "  - %s\n", daemonWarn)
	}
	return nil
}
