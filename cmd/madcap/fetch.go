package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/ghost"
	"madcap/internal/store"
)

func init() {
	rootCmd.AddCommand(fetchCmd)
}

var fetchCmd = &cobra.Command{
	Use:   "fetch <caminho.mcg>",
	Short: "Baixa o arquivo real do Drive, valida o hash BLAKE3 e remove o stub .mcg",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		absArg, err := filepath.Abs(args[0])
		if err != nil {
			return err
		}

		mcgPath := absArg
		if !ghost.IsGhostPath(mcgPath) {
			candidate := ghost.GhostPath(absArg)
			if _, err := os.Stat(candidate); err == nil {
				mcgPath = candidate
			} else {
				return fmt.Errorf("informe um arquivo .mcg válido (não encontrado: %s)", candidate)
			}
		}

		meta, err := ghost.Read(mcgPath)
		if err != nil {
			return err
		}
		origPath := ghost.OriginalPath(mcgPath)

		capRoot, _, relPath, err := resolveCapForPath(origPath)
		if err != nil {
			return err
		}

		ctx := context.Background()
		client, err := newDriveClient(ctx)
		if err != nil {
			return err
		}

		st, err := store.Open(config.CapStateDBPath(capRoot))
		if err != nil {
			return err
		}
		defer st.Close()

		// Download to a temporary file first so we can verify BLAKE3 integrity before replacing .mcg.
		tmpFile, err := os.CreateTemp(filepath.Dir(origPath), ".mc.tmp.*")
		if err != nil {
			return fmt.Errorf("criar arquivo temporário: %w", err)
		}
		tmpPath := tmpFile.Name()
		_ = tmpFile.Close()
		defer os.Remove(tmpPath)

		fmt.Printf("Baixando %s do Google Drive (id=%s)...\n", relPath, meta.DriveFileID)
		if err := client.DownloadFile(ctx, meta.DriveFileID, tmpPath); err != nil {
			return err
		}

		gotHash, gotSize, err := store.HashFile(tmpPath)
		if err != nil {
			return err
		}
		if gotHash != meta.Hash {
			return fmt.Errorf("falha na verificação BLAKE3: esperado %s, obtido %s", meta.Hash, gotHash)
		}

		// Suppress watcher loop before placing the materialized file on disk.
		_ = st.SuppressPath(relPath, 15*time.Second)

		if err := os.Rename(tmpPath, origPath); err != nil {
			return fmt.Errorf("restaurar arquivo %s: %w", origPath, err)
		}
		if err := os.Remove(mcgPath); err != nil {
			return fmt.Errorf("remover stub %s: %w", mcgPath, err)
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
			return fmt.Errorf("atualizar state.db: %w", err)
		}
		_ = st.ClearPending(relPath)

		fmt.Printf("Arquivo restaurado: %s (%s, BLAKE3 validado)\n", origPath, formatBytes(gotSize))
		return nil
	},
}
