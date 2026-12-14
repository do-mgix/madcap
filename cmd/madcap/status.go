package main

import (
	"fmt"
	"os"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/store"
)

func init() {
	rootCmd.AddCommand(statusCmd)
}

var statusCmd = &cobra.Command{
	Use:   "status",
	Short: "Exibe o estado dos Caps, arquivos rastreados, ghosts e fila pendente",
	RunE: func(cmd *cobra.Command, args []string) error {
		if pid, alive := readRunningDaemonPID(); alive {
			fmt.Printf("Daemon: ativo (PID %d)\n\n", pid)
		} else {
			fmt.Printf("Daemon: parado\n\n")
		}

		reg, err := config.LoadCapsRegistry()
		if err != nil {
			return err
		}
		if len(reg.Caps) == 0 {
			fmt.Println("Nenhum Cap registrado. Execute 'madcap init <id>' em um diretório para começar.")
			return nil
		}

		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "ID\tPERFIL\tESTADO\tRASTREADOS\tGHOSTS\tPENDENTES\tTAMANHO\tCAMINHO")

		type pendingDetail struct {
			capID string
			ops   []store.PendingOp
		}
		var allPending []pendingDetail

		for _, entry := range reg.Caps {
			if _, err := os.Stat(config.CapConfigPath(entry.Path)); err != nil {
				_, _ = fmt.Fprintf(tw, "%s\t%s\tAUSENTE\t-\t-\t-\t-\t%s\n", entry.ID, entry.Profile, entry.Path)
				continue
			}

			st, err := store.Open(config.CapStateDBPath(entry.Path))
			if err != nil {
				_, _ = fmt.Fprintf(tw, "%s\t%s\tERRO_DB\t-\t-\t-\t-\t%s\n", entry.ID, entry.Profile, entry.Path)
				continue
			}

			stats, sErr := st.Stats()
			pending, pErr := st.ListPending()
			_ = st.Close()

			if sErr != nil {
				_, _ = fmt.Fprintf(tw, "%s\t%s\tERRO_DB\t-\t-\t-\t-\t%s\n", entry.ID, entry.Profile, entry.Path)
				continue
			}

			_, _ = fmt.Fprintf(tw, "%s\t%s\tOK\t%d\t%d\t%d\t%s\t%s\n",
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
		_ = tw.Flush()

		if len(allPending) > 0 {
			fmt.Println("\nFila pendente:")
			for _, pd := range allPending {
				for _, op := range pd.ops {
					if op.LastError != "" {
						fmt.Printf("  [%s] (%s) %s - erro: %s\n", pd.capID, op.Op, op.RelPath, op.LastError)
					} else {
						fmt.Printf("  [%s] (%s) %s\n", pd.capID, op.Op, op.RelPath)
					}
				}
			}
		}
		return nil
	},
}
