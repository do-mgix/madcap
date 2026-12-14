package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/drive"
	"madcap/internal/ghost"
	"madcap/internal/store"
)

var (
	parallelCapID        string
	parallelRestoreGhost bool
)

func init() {
	parallelCmd.PersistentFlags().StringVar(&parallelCapID, "cap", "", "ID do Cap alvo (padrão: Cap do diretório atual)")
	parallelRestoreCmd.Flags().BoolVar(&parallelRestoreGhost, "ghost", false, "Restaura no Drive e cria apenas o stub .mcg localmente")

	parallelCmd.AddCommand(parallelLsCmd)
	parallelCmd.AddCommand(parallelRestoreCmd)
	rootCmd.AddCommand(parallelCmd)
}

var parallelCmd = &cobra.Command{
	Use:   "parallel",
	Short: "Lista e restaura arquivos removidos na pasta parallel/ (lixeira 14 dias)",
}

var parallelLsCmd = &cobra.Command{
	Use:   "ls",
	Short: "Lista arquivos presentes na pasta parallel/ do Drive",
	RunE: func(cmd *cobra.Command, args []string) error {
		capRoot, capCfg, err := resolveCapByFlagOrCWD(parallelCapID)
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

		items, err := client.ListParallel(ctx, capCfg.DriveParallelFolderID)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			fmt.Printf("Pasta parallel/ do Cap %q está vazia.\n", capCfg.ID)
			return nil
		}

		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "CAMINHO ORIGINAL\tTAMANHO\tEXPIRA EM\tDRIVE FILE ID")
		for _, item := range items {
			expStr := "-"
			if !item.ExpiresAt.IsZero() {
				expStr = item.ExpiresAt.Local().Format("2006-01-02 15:04")
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n",
				item.OrigRelPath,
				formatBytes(item.Size),
				expStr,
				item.FileID,
			)
		}
		_ = tw.Flush()
		return nil
	},
}

var parallelRestoreCmd = &cobra.Command{
	Use:   "restore <caminho>",
	Short: "Move arquivo de parallel/ de volta para live/ e restaura localmente (ou como .mcg)",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		target := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(args[0])), "./")
		capRoot, capCfg, err := resolveCapByFlagOrCWD(parallelCapID)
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

		items, err := client.ListParallel(ctx, capCfg.DriveParallelFolderID)
		if err != nil {
			return err
		}

		var match *drive.ParallelItem
		for i := range items {
			if items[i].OrigRelPath == target || items[i].DriveName == target || items[i].FileID == target {
				match = &items[i]
				break
			}
		}
		if match == nil {
			return fmt.Errorf("arquivo %q não encontrado em parallel/ do Cap %q (use 'madcap parallel ls')", target, capCfg.ID)
		}

		if err := client.RestoreFromParallel(ctx, match.FileID, capCfg.DriveLiveFolderID, match.OrigRelPath); err != nil {
			return err
		}

		st, err := store.Open(config.CapStateDBPath(capRoot))
		if err != nil {
			return err
		}
		defer st.Close()

		destPath := filepath.Join(capRoot, filepath.FromSlash(match.OrigRelPath))
		_ = st.SuppressPath(match.OrigRelPath, 15*time.Second)

		if parallelRestoreGhost {
			if match.Hash == "" {
				// If hash wasn't recorded in Drive appProperties, download briefly to compute it.
				tmp, err := os.CreateTemp("", ".mc.restore.*")
				if err != nil {
					return err
				}
				tmpPath := tmp.Name()
				_ = tmp.Close()
				defer os.Remove(tmpPath)
				if err := client.DownloadFile(ctx, match.FileID, tmpPath); err != nil {
					return err
				}
				h, sz, err := store.HashFile(tmpPath)
				if err != nil {
					return err
				}
				match.Hash = h
				match.Size = sz
			}

			mcgPath := ghost.GhostPath(destPath)
			if err := ghost.Write(mcgPath, ghost.Meta{
				DriveFileID: match.FileID,
				Hash:        match.Hash,
				Size:        match.Size,
			}); err != nil {
				return err
			}
			if err := st.UpsertFile(store.FileRecord{
				RelPath:     match.OrigRelPath,
				Blake3Hash:  match.Hash,
				Size:        match.Size,
				Mtime:       time.Now().UnixNano(),
				DriveFileID: match.FileID,
				IsGhost:     true,
				UpdatedAt:   time.Now().Unix(),
			}); err != nil {
				return err
			}
			fmt.Printf("Restaurado para live/ e criado ghost local: %s\n", mcgPath)
			return nil
		}

		if err := client.DownloadFile(ctx, match.FileID, destPath); err != nil {
			return err
		}
		hash, size, err := store.HashFile(destPath)
		if err != nil {
			return err
		}
		if match.Hash != "" && hash != match.Hash {
			return fmt.Errorf("aviso de integridade: hash esperado %s, obtido %s", match.Hash, hash)
		}
		info, _ := os.Stat(destPath)
		mtime := time.Now().UnixNano()
		if info != nil {
			mtime = info.ModTime().UnixNano()
		}
		if err := st.UpsertFile(store.FileRecord{
			RelPath:     match.OrigRelPath,
			Blake3Hash:  hash,
			Size:        size,
			Mtime:       mtime,
			DriveFileID: match.FileID,
			IsGhost:     false,
			UpdatedAt:   time.Now().Unix(),
		}); err != nil {
			return err
		}

		fmt.Printf("Restaurado para live/ e baixado em: %s (%s)\n", destPath, formatBytes(size))
		return nil
	},
}
