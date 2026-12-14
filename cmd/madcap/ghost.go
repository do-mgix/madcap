package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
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

func init() {
	rootCmd.AddCommand(ghostCmd)
}

var ghostCmd = &cobra.Command{
	Use:   "ghost <alvo>",
	Short: "Garante sincronização no Drive, remove arquivo(s) locais e cria stubs .mcg (aceita arquivo ou diretório)",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return runGhost(context.Background(), ghostOptions{
			Target: args[0],
			StorageFactory: func(ctx context.Context) (drive.Storage, error) {
				return newDriveClient(ctx)
			},
			Out: cmd.OutOrStdout(),
		})
	},
}

type ghostOptions struct {
	Target         string
	StorageFactory func(ctx context.Context) (drive.Storage, error)
	Out            io.Writer
}

func runGhost(ctx context.Context, opts ghostOptions) error {
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}

	absPath, err := filepath.Abs(opts.Target)
	if err != nil {
		return err
	}
	absPath = filepath.Clean(absPath)

	info, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("caminho não encontrado: %w", err)
	}

	if opts.StorageFactory == nil {
		return fmt.Errorf("cliente Google Drive indisponível")
	}

	if info.IsDir() {
		return runGhostDirectory(ctx, absPath, opts.StorageFactory, out)
	}
	return runGhostSingleFile(ctx, absPath, info, opts.StorageFactory, out)
}

func runGhostSingleFile(
	ctx context.Context,
	absPath string,
	info os.FileInfo,
	storageFactory func(context.Context) (drive.Storage, error),
	out io.Writer,
) error {
	if ghost.IsGhostPath(absPath) {
		return fmt.Errorf("%s já é um arquivo ghost (.mcg)", absPath)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s não é um arquivo regular", absPath)
	}

	capRoot, capCfg, relPath, err := resolveCapForPath(absPath)
	if err != nil {
		return err
	}

	storage, err := storageFactory(ctx)
	if err != nil {
		return err
	}
	if err := ensureCapDriveFolders(ctx, storage, capRoot, &capCfg); err != nil {
		return err
	}

	st, err := store.Open(config.CapStateDBPath(capRoot))
	if err != nil {
		return err
	}
	defer st.Close()

	mcgPath, freed, err := convertFileToGhost(ctx, storage, st, capCfg, absPath, relPath, info, out, "")
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "Convertido para ghost: %s (%s liberados)\n", mcgPath, formatBytes(freed))
	return nil
}

func runGhostDirectory(
	ctx context.Context,
	absDir string,
	storageFactory func(context.Context) (drive.Storage, error),
	out io.Writer,
) error {
	capRoot, capCfg, _, err := resolveCapForPath(absDir)
	if err != nil {
		return err
	}

	matcher, err := config.LoadIgnoreFile(capRoot)
	if err != nil {
		return fmt.Errorf("carregar .mc/ignore: %w", err)
	}
	reg, _ := config.LoadCapsRegistry()

	type fileTarget struct {
		absPath string
		relPath string
		info    os.FileInfo
	}
	var targets []fileTarget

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

		if !d.Type().IsRegular() {
			return nil
		}
		if ghost.IsGhostPath(cleanP) || strings.HasPrefix(d.Name(), ".mc.tmp.") {
			return nil
		}
		rel, rErr := filepath.Rel(capRoot, cleanP)
		if rErr != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if matcher.Match(relSlash, false) {
			return nil
		}
		fInfo, iErr := d.Info()
		if iErr != nil {
			return nil
		}
		targets = append(targets, fileTarget{
			absPath: cleanP,
			relPath: relSlash,
			info:    fInfo,
		})
		return nil
	})
	if walkErr != nil {
		return walkErr
	}

	sort.Slice(targets, func(i, j int) bool {
		return targets[i].relPath < targets[j].relPath
	})

	if len(targets) == 0 {
		_, _ = fmt.Fprintf(out, "Nenhum arquivo elegível para converter em ghost em %s.\n", absDir)
		return nil
	}

	storage, err := storageFactory(ctx)
	if err != nil {
		return err
	}
	if err := ensureCapDriveFolders(ctx, storage, capRoot, &capCfg); err != nil {
		return err
	}

	st, err := store.Open(config.CapStateDBPath(capRoot))
	if err != nil {
		return err
	}
	defer st.Close()

	var totalFreed int64
	for i, tgt := range targets {
		prefix := fmt.Sprintf("[%d/%d]", i+1, len(targets))
		_, freed, err := convertFileToGhost(ctx, storage, st, capCfg, tgt.absPath, tgt.relPath, tgt.info, out, prefix)
		if err != nil {
			return fmt.Errorf("%s falha ao converter %s para ghost: %w", prefix, tgt.relPath, err)
		}
		totalFreed += freed
	}

	_, _ = fmt.Fprintf(out, "Concluído: %d arquivo(s) convertido(s) para ghost (%s liberados).\n", len(targets), formatBytes(totalFreed))
	return nil
}

func convertFileToGhost(
	ctx context.Context,
	storage drive.Storage,
	st *store.Store,
	capCfg config.CapConfig,
	absPath, relPath string,
	info os.FileInfo,
	out io.Writer,
	progressPrefix string,
) (string, int64, error) {
	hash, size, err := store.HashFile(absPath)
	if err != nil {
		return "", 0, err
	}

	rec, err := st.GetFile(relPath)
	if err != nil {
		return "", 0, err
	}

	driveFileID := ""
	needUpload := true
	if rec != nil && rec.DriveFileID != "" {
		driveFileID = rec.DriveFileID
		if !rec.IsGhost && rec.Blake3Hash == hash && rec.Size == size {
			needUpload = false
		}
	}

	if needUpload {
		if progressPrefix != "" {
			_, _ = fmt.Fprintf(out, "%s sincronizando e convertendo %s\n", progressPrefix, relPath)
		} else {
			_, _ = fmt.Fprintf(out, "Sincronizando %s com o Google Drive antes de converter para ghost...\n", relPath)
		}
		driveFileID, err = storage.UploadFile(
			ctx,
			capCfg.ID,
			capCfg.DriveLiveFolderID,
			driveFileID,
			relPath,
			absPath,
			hash,
		)
		if err != nil {
			return "", 0, fmt.Errorf("upload antes de ghost: %w", err)
		}
	} else if progressPrefix != "" {
		_, _ = fmt.Fprintf(out, "%s convertendo %s (já sincronizado)\n", progressPrefix, relPath)
	}

	// Sinaliza ao daemon via state.db para ignorar a remoção do arquivo original,
	// impedindo que o arquivo seja movido para parallel/.
	_ = st.SuppressPath(relPath, 20*time.Second)

	meta := ghost.Meta{
		DriveFileID: driveFileID,
		Hash:        hash,
		Size:        size,
	}
	mcgPath, err := ghost.ReplaceWithGhost(absPath, meta)
	if err != nil {
		return "", 0, err
	}

	if err := st.UpsertFile(store.FileRecord{
		RelPath:     relPath,
		Blake3Hash:  hash,
		Size:        size,
		Mtime:       info.ModTime().UnixNano(),
		DriveFileID: driveFileID,
		IsGhost:     true,
		UpdatedAt:   time.Now().Unix(),
	}); err != nil {
		return "", 0, fmt.Errorf("atualizar state.db: %w", err)
	}
	_ = st.ClearPending(relPath)
	return mcgPath, size, nil
}
