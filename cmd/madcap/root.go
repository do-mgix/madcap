package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/drive"
)

var rootCmd = &cobra.Command{
	Use:           "madcap",
	Short:         "Sincronização contínua estilo Git com Google Drive (BYOC)",
	Long:          "madcap é um gerenciador de sincronização contínua para Ubuntu Linux usando o Google Drive do próprio usuário (BYOC).",
	SilenceUsage:  true,
	SilenceErrors: true,
}

func Execute() error {
	return rootCmd.Execute()
}

func newDriveClient(ctx context.Context) (*drive.Client, error) {
	credsPath, err := config.CredentialsPath()
	if err != nil {
		return nil, err
	}
	tokenPath, err := config.TokenPath()
	if err != nil {
		return nil, err
	}
	return drive.NewClient(ctx, credsPath, tokenPath)
}

// resolveCapForPath resolves the closest Cap for targetPath using caps.toml first,
// falling back to walking parent directories for .mc/config.toml.
func resolveCapForPath(targetPath string) (capRoot string, capCfg config.CapConfig, relPath string, err error) {
	absTarget, err := filepath.Abs(targetPath)
	if err != nil {
		return "", config.CapConfig{}, "", err
	}
	absTarget = filepath.Clean(absTarget)

	reg, regErr := config.LoadCapsRegistry()
	if regErr == nil && len(reg.Caps) > 0 {
		if entry, rel, rErr := config.ResolveCap(absTarget, reg.Caps); rErr == nil {
			cfg, cErr := config.LoadCapConfig(entry.Path)
			if cErr != nil {
				return "", config.CapConfig{}, "", cErr
			}
			return entry.Path, cfg, rel, nil
		}
	}

	nearest, err := config.FindNearestCapDir(absTarget)
	if err != nil {
		return "", config.CapConfig{}, "", err
	}
	rel, err := filepath.Rel(nearest, absTarget)
	if err != nil {
		return "", config.CapConfig{}, "", err
	}
	cfg, err := config.LoadCapConfig(nearest)
	if err != nil {
		return "", config.CapConfig{}, "", err
	}
	return nearest, cfg, filepath.ToSlash(rel), nil
}

// resolveCapByFlagOrCWD selects a Cap either by --cap <id> or from the current working directory.
func resolveCapByFlagOrCWD(capID string) (capRoot string, capCfg config.CapConfig, err error) {
	if capID != "" {
		reg, err := config.LoadCapsRegistry()
		if err != nil {
			return "", config.CapConfig{}, err
		}
		for _, entry := range reg.Caps {
			if entry.ID == capID {
				cfg, err := config.LoadCapConfig(entry.Path)
				if err != nil {
					return "", config.CapConfig{}, err
				}
				return entry.Path, cfg, nil
			}
		}
		return "", config.CapConfig{}, fmt.Errorf("cap %q não encontrado em ~/.config/madcap/caps.toml", capID)
	}

	cwd, err := os.Getwd()
	if err != nil {
		return "", config.CapConfig{}, err
	}
	root, cfg, _, err := resolveCapForPath(cwd)
	return root, cfg, err
}

func ensureCapDriveFolders(ctx context.Context, client *drive.Client, capRoot string, cfg *config.CapConfig) error {
	if cfg.DriveLiveFolderID != "" && cfg.DriveParallelFolderID != "" {
		return nil
	}
	folders, err := client.EnsureCapFolders(ctx, cfg.ID)
	if err != nil {
		return err
	}
	cfg.DriveCapFolderID = folders.CapID
	cfg.DriveLiveFolderID = folders.LiveID
	cfg.DriveParallelFolderID = folders.ParallelID
	return config.SaveCapConfig(capRoot, *cfg)
}

func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}
