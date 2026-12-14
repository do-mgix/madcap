package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/drive"
	"madcap/internal/store"
)

func init() {
	rootCmd.AddCommand(statusCmd)
}

var statusCmd = &cobra.Command{
	Use:   "status",
	Short: "Exibe o estado dos Caps locais e remotos, arquivos rastreados, ghosts e fila pendente",
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return runStatus(ctx, statusOptions{
			StorageFactory: func(ctx context.Context) (drive.Storage, error) {
				return newDriveClient(ctx)
			},
			Out: cmd.OutOrStdout(),
		})
	},
}

type statusOptions struct {
	StorageFactory func(ctx context.Context) (drive.Storage, error)
	Out            io.Writer
}

func runStatus(ctx context.Context, opts statusOptions) error {
	out := opts.Out
	if out == nil {
		out = os.Stdout
	}

	if pid, alive := readRunningDaemonPID(); alive {
		_, _ = fmt.Fprintf(out, "Daemon: ativo (PID %d)\n\n", pid)
	} else {
		_, _ = fmt.Fprintf(out, "Daemon: parado\n\n")
	}

	reg, err := config.LoadCapsRegistry()
	if err != nil {
		return err
	}

	localIDs := make(map[string]struct{}, len(reg.Caps))
	for _, entry := range reg.Caps {
		localIDs[entry.ID] = struct{}{}
	}

	var remoteUnattached []drive.RemoteCap
	var remoteErr error
	if opts.StorageFactory != nil {
		storage, err := opts.StorageFactory(ctx)
		if err != nil {
			remoteErr = err
		} else {
			remoteCaps, err := storage.ListRemoteCaps(ctx)
			if err != nil {
				remoteErr = err
			} else {
				for _, rc := range remoteCaps {
					if _, existsLocally := localIDs[rc.ID]; !existsLocally {
						remoteUnattached = append(remoteUnattached, rc)
					}
				}
			}
		}
	}

	if len(reg.Caps) == 0 && len(remoteUnattached) == 0 {
		_, _ = fmt.Fprintln(out, "Nenhum Cap registrado. Execute 'madcap init <id>' em um diretório para começar.")
		if remoteErr != nil {
			_, _ = fmt.Fprintf(out, "\nAviso: não foi possível consultar Caps remotos no Google Drive (%v).\n", remoteErr)
		}
		return nil
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "ID\tORIGIN\tPERFIL\tESTADO\tRASTREADOS\tGHOSTS\tPENDENTES\tTAMANHO\tCAMINHO")

	type pendingDetail struct {
		capID string
		ops   []store.PendingOp
	}
	var allPending []pendingDetail

	for _, entry := range reg.Caps {
		if _, err := os.Stat(config.CapConfigPath(entry.Path)); err != nil {
			_, _ = fmt.Fprintf(tw, "%s\tlocal\t%s\tAUSENTE\t-\t-\t-\t-\t%s\n", entry.ID, entry.Profile, entry.Path)
			continue
		}

		st, err := store.Open(config.CapStateDBPath(entry.Path))
		if err != nil {
			_, _ = fmt.Fprintf(tw, "%s\tlocal\t%s\tERRO_DB\t-\t-\t-\t-\t%s\n", entry.ID, entry.Profile, entry.Path)
			continue
		}

		stats, sErr := st.Stats()
		pending, pErr := st.ListPending()
		_ = st.Close()

		if sErr != nil {
			_, _ = fmt.Fprintf(tw, "%s\tlocal\t%s\tERRO_DB\t-\t-\t-\t-\t%s\n", entry.ID, entry.Profile, entry.Path)
			continue
		}

		_, _ = fmt.Fprintf(tw, "%s\tlocal\t%s\tOK\t%d\t%d\t%d\t%s\t%s\n",
			entry.ID,
			entry.Profile,
			stats.TrackedFiles,
			stats.GhostFiles,
			stats.PendingOps,
			formatBytes(stats.TotalSize),
			entry.Path,
		)
		if pErr == nil && len(pending) > 0 {
			allPending = append(allPending, pendingDetail{capID: entry.ID, ops: pending})
		}
	}

	for _, rc := range remoteUnattached {
		_, _ = fmt.Fprintf(tw, "%s\tremote (not attached)\t-\tREMOTO\t-\t-\t-\t-\tdrive://madcap/%s\n", rc.ID, rc.ID)
	}
	_ = tw.Flush()

	if len(allPending) > 0 {
		_, _ = fmt.Fprintln(out, "\nFila pendente:")
		for _, pd := range allPending {
			for _, op := range pd.ops {
				if op.LastError != "" {
					_, _ = fmt.Fprintf(out, "  [%s] (%s) %s - erro: %s\n", pd.capID, op.Op, op.RelPath, op.LastError)
				} else {
					_, _ = fmt.Fprintf(out, "  [%s] (%s) %s\n", pd.capID, op.Op, op.RelPath)
				}
			}
		}
	}

	if remoteErr != nil {
		_, _ = fmt.Fprintf(out, "\nAviso: não foi possível consultar Caps remotos no Google Drive (%v).\n", remoteErr)
	}
	return nil
}
