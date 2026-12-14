package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/exec"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"madcap/internal/config"
	"madcap/internal/ipc"
	"madcap/internal/watcher"
)

var (
	serviceDaemon      bool
	serviceSyncOnStart bool
	servicePprofAddr   string
)

func init() {
	serviceStartCmd.Flags().BoolVar(&serviceDaemon, "daemon", false, "Executa o daemon em segundo plano (detached)")
	serviceStartCmd.Flags().BoolVar(&serviceSyncOnStart, "sync-on-start", true, "Sincroniza arquivos locais pendentes ao iniciar o daemon")
	serviceStartCmd.Flags().StringVar(&servicePprofAddr, "pprof", "", "Endereço para servidor net/http/pprof (ex: localhost:6060)")

	serviceCmd.AddCommand(serviceStartCmd)
	serviceCmd.AddCommand(serviceStopCmd)
	rootCmd.AddCommand(serviceCmd)
}

var serviceCmd = &cobra.Command{
	Use:   "service",
	Short: "Gerencia o daemon global de sincronização do madcap",
}

var serviceStartCmd = &cobra.Command{
	Use:   "start",
	Short: "Inicia o daemon monitorando todos os Caps registrados",
	RunE: func(cmd *cobra.Command, args []string) error {
		if serviceDaemon {
			return spawnBackgroundDaemon()
		}

		// Cap Go heap memory aggressively for a lightweight resident daemon.
		debug.SetMemoryLimit(48 << 20)
		debug.SetGCPercent(20)

		reg, err := config.LoadCapsRegistry()
		if err != nil {
			return err
		}
		if len(reg.Caps) == 0 {
			return errors.New("nenhum Cap registrado em ~/.config/madcap/caps.toml (execute 'madcap init <id>' primeiro)")
		}

		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		client, err := newDriveClient(ctx)
		if err != nil {
			return err
		}

		if _, err := config.EnsureGlobalConfigDir(); err != nil {
			return err
		}
		pidPath, err := config.DaemonPIDPath()
		if err != nil {
			return err
		}
		_ = os.WriteFile(pidPath, []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600)
		defer os.Remove(pidPath)

		logger := log.New(os.Stdout, "[madcap] ", log.LstdFlags)

		sockPath, err := config.DaemonSocketPath()
		if err != nil {
			return err
		}
		ipcServer, err := ipc.NewServer(sockPath)
		if err != nil {
			return fmt.Errorf("iniciar socket IPC %s: %w", sockPath, err)
		}
		defer ipcServer.Close()

		if servicePprofAddr != "" {
			go func() {
				logger.Printf("pprof escutando em http://%s/debug/pprof/", servicePprofAddr)
				if err := http.ListenAndServe(servicePprofAddr, nil); err != nil {
					logger.Printf("erro no servidor pprof: %v", err)
				}
			}()
		}
		d, err := watcher.NewDaemon(ctx, client, reg.Caps, watcher.Options{
			Debounce:    watcher.DefaultDebounce,
			SyncOnStart: serviceSyncOnStart,
			Logger:      logger,
			IPC:         ipcServer,
		})
		if err != nil {
			return err
		}
		defer d.Close()

		// Recarrega caps.toml dinamicamente ao receber SIGHUP (ex: após `madcap dispach`).
		sighupCh := make(chan os.Signal, 1)
		signal.Notify(sighupCh, syscall.SIGHUP)
		defer signal.Stop(sighupCh)
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-sighupCh:
					logger.Printf("SIGHUP recebido: recarregando ~/.config/madcap/caps.toml...")
					updatedReg, rErr := config.LoadCapsRegistry()
					if rErr != nil {
						logger.Printf("erro ao recarregar caps.toml: %v", rErr)
						continue
					}
					if rErr := d.ReloadCaps(ctx, updatedReg.Caps); rErr != nil {
						logger.Printf("erro ao aplicar recarregamento de caps: %v", rErr)
					}
				}
			}
		}()

		logger.Printf("daemon iniciado (PID %d)", os.Getpid())
		if err := d.Run(ctx); err != nil {
			return err
		}
		logger.Printf("daemon encerrado")
		return nil
	},
}

var serviceStopCmd = &cobra.Command{
	Use:   "stop",
	Short: "Encerra o daemon em execução (se iniciado em segundo plano)",
	RunE: func(cmd *cobra.Command, args []string) error {
		pid, alive := readRunningDaemonPID()
		if !alive {
			return errors.New("nenhum daemon madcap em execução")
		}
		proc, err := os.FindProcess(pid)
		if err != nil {
			return err
		}
		if err := proc.Signal(syscall.SIGTERM); err != nil {
			return fmt.Errorf("enviar SIGTERM ao PID %d: %w", pid, err)
		}
		fmt.Printf("Sinal de parada enviado ao daemon (PID %d).\n", pid)
		return nil
	},
}

func spawnBackgroundDaemon() error {
	if pid, alive := readRunningDaemonPID(); alive {
		return fmt.Errorf("daemon já está em execução (PID %d)", pid)
	}
	if _, err := config.EnsureGlobalConfigDir(); err != nil {
		return err
	}
	logPath, err := config.DaemonLogPath()
	if err != nil {
		return err
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("abrir arquivo de log %s: %w", logPath, err)
	}
	defer logFile.Close()

	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("localizar binário madcap: %w", err)
	}
	childArgs := []string{"service", "start", fmt.Sprintf("--sync-on-start=%v", serviceSyncOnStart)}
	if servicePprofAddr != "" {
		childArgs = append(childArgs, "--pprof", servicePprofAddr)
	}
	child := exec.Command(exe, childArgs...)
	child.Stdout = logFile
	child.Stderr = logFile
	child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if err := child.Start(); err != nil {
		return fmt.Errorf("iniciar daemon em segundo plano: %w", err)
	}
	fmt.Printf("Daemon madcap iniciado em segundo plano (PID %d).\nLogs: %s\n", child.Process.Pid, logPath)
	return nil
}

func readRunningDaemonPID() (int, bool) {
	pidPath, err := config.DaemonPIDPath()
	if err != nil {
		return 0, false
	}
	b, err := os.ReadFile(pidPath)
	if err != nil {
		return 0, false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 0 {
		return 0, false
	}
	if err := syscall.Kill(pid, 0); err != nil {
		return pid, false
	}
	return pid, true
}
