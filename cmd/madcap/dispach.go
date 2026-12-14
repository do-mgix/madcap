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
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/drive"
	"madcap/internal/ghost"
	"madcap/internal/store"
)

var (
	dispachForce  bool
	dispachRemote bool
)

func init() {
	dispachCmd.Flags().BoolVar(&dispachForce, "force", false, "Força a desvinculação mesmo existindo arquivos ghost (.mcg) no Cap")
	dispachCmd.Flags().BoolVar(&dispachRemote, "remote", false, "Também move a pasta madcap/<cap-id> no Google Drive para a lixeira")
	rootCmd.AddCommand(dispachCmd)
}

var dispachCmd = &cobra.Command{
	Use:     "dispach <cap-id>",
	Aliases: []string{"dispatch"},
	Short:   "Desvincula e remove um Cap da máquina local, apagando a pasta .mc/",
	Args:    cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return runDispach(context.Background(), dispachOptions{
			CapID:  args[0],
			Force:  dispachForce,
			Remote: dispachRemote,
			StorageFactory: func(ctx context.Context) (drive.Storage, error) {
				return newDriveClient(ctx)
			},
			NotifyDaemon: notifyRunningDaemonReload,
			Out:          cmd.OutOrStdout(),
		})
	},
}

type dispachOptions struct {
	CapID          string
	Force          bool
	Remote         bool
	StorageFactory func(ctx context.Context) (drive.Storage, error)
	NotifyDaemon   func() (pid int, reloaded bool, warn string)
	Out            io.Writer
}

func runDispach(ctx context.Context, opts dispachOptions) error {
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}

	capID := strings.TrimSpace(opts.CapID)
	if capID == "" {
		return fmt.Errorf("id de Cap inválido: informe <cap-id>")
	}

	// 1. Localizar o Cap em ~/.config/madcap/caps.toml.
	reg, err := config.LoadCapsRegistry()
	if err != nil {
		return err
	}
	entry, found := config.FindCapByID(capID, reg.Caps)
	if !found {
		return capNotFoundError(capID, reg.Caps)
	}

	// 2. Checagem de segurança (.mcg no diretório do Cap e is_ghost = 1 em .mc/state.db).
	ghostCount, err := countCapGhosts(entry, reg.Caps)
	if err != nil {
		return fmt.Errorf("verificar arquivos ghost do Cap %q: %w", capID, err)
	}
	if ghostCount > 0 && !opts.Force {
		return fmt.Errorf(
			"abortado: o Cap %q possui %d arquivo(s) ghost (.mcg). "+
				"Restaure-os antes com 'madcap fetch <arquivo.mcg>' ou execute novamente com '--force' para remover mesmo assim",
			capID, ghostCount,
		)
	}

	// 3. Google Drive (opcional via --remote). Executado antes de remover .mc/ para poder ler drive_cap_folder_id
	// e permitir nova tentativa caso ocorra falha de rede/autenticação.
	remoteTrashed := false
	if opts.Remote {
		var driveCapFolderID string
		if cfg, cErr := config.LoadCapConfig(entry.Path); cErr == nil {
			driveCapFolderID = cfg.DriveCapFolderID
		}
		if opts.StorageFactory == nil {
			return fmt.Errorf("cliente Google Drive indisponível para remoção remota")
		}
		storage, err := opts.StorageFactory(ctx)
		if err != nil {
			return fmt.Errorf("conectar ao Google Drive: %w", err)
		}
		trashed, err := storage.TrashCapFolder(ctx, capID, driveCapFolderID)
		if err != nil {
			return fmt.Errorf("mover madcap/%s para a lixeira do Google Drive: %w", capID, err)
		}
		remoteTrashed = trashed
	}

	// 4. Remover do registro global (~/.config/madcap/caps.toml) de forma atômica.
	if _, err := config.UnregisterCap(capID); err != nil {
		return fmt.Errorf("remover Cap %q do registro global: %w", capID, err)
	}

	// 5. Sincronia com o daemon em execução antes de remover .mc/, evitando recriação de state.db ou erros no watcher.
	var daemonPID int
	var daemonReloaded bool
	var daemonWarn string
	if opts.NotifyDaemon != nil {
		daemonPID, daemonReloaded, daemonWarn = opts.NotifyDaemon()
	}

	// 6. Remover apenas a pasta .mc/ (nunca os arquivos do usuário dentro do diretório do Cap).
	metaDir := config.MetaDir(entry.Path)
	if filepath.Base(metaDir) != config.MetaDirName {
		return fmt.Errorf("caminho de metadados inesperado: %s", metaDir)
	}
	if err := os.RemoveAll(metaDir); err != nil {
		return fmt.Errorf("remover diretório %s: %w", metaDir, err)
	}

	_, _ = fmt.Fprintf(out, "Cap %q desvinculado de %s.\n", capID, entry.Path)
	if ghostCount > 0 && opts.Force {
		_, _ = fmt.Fprintf(out, "  Aviso: %d arquivo(s) ghost (.mcg) permaneceram no diretório (--force).\n", ghostCount)
	}
	_, _ = fmt.Fprintf(out, "  - Removido de ~/.config/madcap/caps.toml\n")
	_, _ = fmt.Fprintf(out, "  - Pasta %s removida (arquivos locais preservados)\n", metaDir)
	if opts.Remote {
		if remoteTrashed {
			_, _ = fmt.Fprintf(out, "  - Pasta remota madcap/%s movida para a lixeira do Google Drive\n", capID)
		} else {
			_, _ = fmt.Fprintf(out, "  - Pasta remota madcap/%s não encontrada no Google Drive\n", capID)
		}
	} else {
		_, _ = fmt.Fprintf(out, "  - Backup remoto no Google Drive mantido intacto (use --remote para mover madcap/%s para a lixeira)\n", capID)
	}
	if daemonReloaded {
		_, _ = fmt.Fprintf(out, "  - Daemon (PID %d) recarregado automaticamente (SIGHUP)\n", daemonPID)
	} else if daemonWarn != "" {
		_, _ = fmt.Fprintf(out, "  - %s\n", daemonWarn)
	}
	return nil
}

func capNotFoundError(capID string, caps []config.CapEntry) error {
	if len(caps) == 0 {
		return fmt.Errorf("cap %q não encontrado em ~/.config/madcap/caps.toml (nenhum Cap registrado)", capID)
	}
	ids := make([]string, 0, len(caps))
	for _, c := range caps {
		ids = append(ids, c.ID)
	}
	sort.Strings(ids)
	return fmt.Errorf("cap %q não encontrado em ~/.config/madcap/caps.toml. Caps disponíveis: %s", capID, strings.Join(ids, ", "))
}

// countCapGhosts counts unique ghost files belonging to entry, checking both .mcg files on disk
// and rows marked is_ghost = 1 in .mc/state.db (always closing state.db before returning).
func countCapGhosts(entry config.CapEntry, allCaps []config.CapEntry) (int, error) {
	ghosts := make(map[string]struct{})

	if info, err := os.Stat(entry.Path); err == nil && info.IsDir() {
		walkErr := filepath.WalkDir(entry.Path, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if d.IsDir() {
				if d.Name() == config.MetaDirName {
					return filepath.SkipDir
				}
				if p != entry.Path {
					if resolved, _, rErr := config.ResolveCap(p, allCaps); rErr == nil && resolved.ID != entry.ID {
						return filepath.SkipDir
					}
				}
				return nil
			}
			if ghost.IsGhostPath(p) {
				rel, rErr := filepath.Rel(entry.Path, p)
				if rErr == nil {
					origRel := ghost.OriginalPath(filepath.ToSlash(rel))
					ghosts[origRel] = struct{}{}
				}
			}
			return nil
		})
		if walkErr != nil {
			return 0, walkErr
		}
	}

	dbPath := config.CapStateDBPath(entry.Path)
	if _, err := os.Stat(dbPath); err == nil {
		st, err := store.Open(dbPath)
		if err != nil {
			return 0, fmt.Errorf("abrir %s: %w", dbPath, err)
		}
		files, listErr := st.ListFiles()
		_ = st.Close()
		if listErr != nil {
			return 0, fmt.Errorf("ler %s: %w", dbPath, listErr)
		}
		for _, f := range files {
			if f.IsGhost {
				ghosts[ghost.OriginalPath(filepath.ToSlash(f.RelPath))] = struct{}{}
			}
		}
	}

	return len(ghosts), nil
}

func notifyRunningDaemonReload() (int, bool, string) {
	pid, alive := readRunningDaemonPID()
	if !alive {
		return 0, false, ""
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return pid, false, fmt.Sprintf("Aviso: daemon ativo (PID %d), mas não foi possível sinalizá-lo (%v). Reinicie com 'madcap service stop && madcap service start --daemon'.", pid, err)
	}
	if err := proc.Signal(syscall.SIGHUP); err != nil {
		return pid, false, fmt.Sprintf("Aviso: daemon ativo (PID %d), mas falha ao enviar SIGHUP (%v). Reinicie com 'madcap service stop && madcap service start --daemon'.", pid, err)
	}
	// Aguarda brevemente o daemon fechar state.db e remover os watches antes da exclusão de .mc/.
	time.Sleep(150 * time.Millisecond)
	return pid, true, ""
}
