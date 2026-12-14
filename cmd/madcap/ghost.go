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
	rootCmd.AddCommand(ghostCmd)
}

var ghostCmd = &cobra.Command{
	Use:   "ghost <caminho>",
	Short: "Garante sincronização no Drive, remove o arquivo local e cria o stub .mcg",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		absPath, err := filepath.Abs(args[0])
		if err != nil {
			return err
		}
		if ghost.IsGhostPath(absPath) {
			return fmt.Errorf("%s já é um arquivo ghost (.mcg)", absPath)
		}

		info, err := os.Stat(absPath)
		if err != nil {
			return fmt.Errorf("arquivo não encontrado: %w", err)
		}
		if info.IsDir() {
			return fmt.Errorf("%s é um diretório; informe um arquivo regular", absPath)
		}

		capRoot, capCfg, relPath, err := resolveCapForPath(absPath)
		if err != nil {
			return err
		}

		ctx := context.Background()
		client, err := newDriveClient(ctx)
		if err != nil {
			return err
		}
		if err := ensureCapDriveFolders(ctx, client, capRoot, &capCfg); err != nil {
			return err
		}

		st, err := store.Open(config.CapStateDBPath(capRoot))
		if err != nil {
			return err
		}
		defer st.Close()

		hash, size, err := store.HashFile(absPath)
		if err != nil {
			return err
		}

		rec, err := st.GetFile(relPath)
		if err != nil {
			return err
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
			fmt.Printf("Sincronizando %s com o Google Drive antes de converter para ghost...\n", relPath)
			driveFileID, err = client.UploadFile(
				ctx,
				capCfg.ID,
				capCfg.DriveLiveFolderID,
				driveFileID,
				relPath,
				absPath,
				hash,
			)
			if err != nil {
				return fmt.Errorf("upload antes de ghost: %w", err)
			}
		}

		// Prevent running daemon from interpreting removal of the original file as `rm`.
		_ = st.SuppressPath(relPath, 15*time.Second)

		meta := ghost.Meta{
			DriveFileID: driveFileID,
			Hash:        hash,
			Size:        size,
		}
		mcgPath, err := ghost.ReplaceWithGhost(absPath, meta)
		if err != nil {
			return err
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
			return fmt.Errorf("atualizar state.db: %w", err)
		}
		_ = st.ClearPending(relPath)

		fmt.Printf("Convertido para ghost: %s (%s liberados)\n", mcgPath, formatBytes(size))
		return nil
	},
}
