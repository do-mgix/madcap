package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/store"
)

var (
	initProfile string
	initOffline bool
)

func init() {
	initCmd.Flags().StringVar(&initProfile, "profile", "user", "Perfil de ignore e ghost (user|dev|full|custom)")
	initCmd.Flags().BoolVar(&initOffline, "offline", false, "Inicializa apenas localmente sem criar pastas no Drive agora")
	rootCmd.AddCommand(initCmd)
}

var initCmd = &cobra.Command{
	Use:   "init <id>",
	Short: "Inicializa o diretório atual como um Cap do madcap",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		capID := strings.TrimSpace(args[0])
		if capID == "" || strings.ContainsAny(capID, `/\ `) || capID == "." || capID == ".." {
			return fmt.Errorf("id de Cap inválido %q (use apenas letras, números, '-' ou '_')", capID)
		}
		if !config.ValidProfile(initProfile) {
			return fmt.Errorf("%w: %q", config.ErrInvalidProfile, initProfile)
		}

		cwd, err := os.Getwd()
		if err != nil {
			return fmt.Errorf("obter diretório atual: %w", err)
		}
		absRoot, err := filepath.Abs(cwd)
		if err != nil {
			return err
		}

		cfg, err := config.DefaultCapConfig(capID, initProfile)
		if err != nil {
			return err
		}

		if !initOffline {
			ctx := context.Background()
			client, err := newDriveClient(ctx)
			if err != nil {
				return fmt.Errorf("conectar ao Google Drive: %w", err)
			}
			fmt.Printf("Criando estrutura madcap/%s/{live,parallel} no Google Drive...\n", capID)
			folders, err := client.EnsureCapFolders(ctx, capID)
			if err != nil {
				return fmt.Errorf("criar pastas no Google Drive: %w", err)
			}
			cfg.DriveCapFolderID = folders.CapID
			cfg.DriveLiveFolderID = folders.LiveID
			cfg.DriveParallelFolderID = folders.ParallelID
		}

		if err := os.MkdirAll(config.MetaDir(absRoot), 0o755); err != nil {
			return fmt.Errorf("criar pasta .mc/: %w", err)
		}

		if err := config.SaveCapConfig(absRoot, cfg); err != nil {
			return err
		}

		ignorePath := config.CapIgnorePath(absRoot)
		if _, err := os.Stat(ignorePath); os.IsNotExist(err) {
			if err := os.WriteFile(ignorePath, []byte(config.DefaultIgnoreContent(initProfile)), 0o644); err != nil {
				return fmt.Errorf("criar .mc/ignore: %w", err)
			}
		}

		st, err := store.Open(config.CapStateDBPath(absRoot))
		if err != nil {
			return fmt.Errorf("inicializar .mc/state.db: %w", err)
		}
		_ = st.Close()

		if err := config.RegisterCap(config.CapEntry{
			ID:      capID,
			Path:    absRoot,
			Profile: initProfile,
		}); err != nil {
			return fmt.Errorf("registrar Cap globalmente: %w", err)
		}

		fmt.Printf("Cap %q inicializado em %s (perfil: %s)\n", capID, absRoot, initProfile)
		if cfg.DriveLiveFolderID != "" {
			fmt.Printf("  Drive live/:     %s\n", cfg.DriveLiveFolderID)
			fmt.Printf("  Drive parallel/: %s\n", cfg.DriveParallelFolderID)
		}
		return nil
	},
}
