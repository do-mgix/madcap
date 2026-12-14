package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"

	"madcap/internal/config"
	"madcap/internal/ipc"
)

func init() {
	rootCmd.AddCommand(watchCmd)
}

var watchCmd = &cobra.Command{
	Use:   "watch",
	Short: "Monitora em tempo real a fila e transferências do daemon madcap",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		sockPath, err := config.DaemonSocketPath()
		if err != nil {
			return err
		}
		return runWatch(sockPath, os.Stdin, cmd.OutOrStdout())
	},
}

type watchState struct {
	mu           sync.Mutex
	queue        ipc.QueueState
	active       map[string]ipc.TransferProgress
	recent       []ipc.LogEvent
	scrollOffset int
}

func newWatchState() *watchState {
	return &watchState{
		active: make(map[string]ipc.TransferProgress),
	}
}

func (w *watchState) apply(msg ipc.Message) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if msg.Queue != nil {
		w.queue = *msg.Queue
	}

	switch msg.Type {
	case "snapshot":
		w.active = make(map[string]ipc.TransferProgress, len(msg.Transfers))
		for _, t := range msg.Transfers {
			if !t.Done {
				w.active[t.ID] = t
			}
		}
		if len(msg.Recent) > ipc.MaxRecentEvents {
			msg.Recent = msg.Recent[len(msg.Recent)-ipc.MaxRecentEvents:]
		}
		w.recent = append([]ipc.LogEvent(nil), msg.Recent...)
	case "transfer":
		if msg.Transfer != nil {
			if msg.Transfer.Done {
				delete(w.active, msg.Transfer.ID)
			} else {
				w.active[msg.Transfer.ID] = *msg.Transfer
			}
		}
	case "event":
		if msg.Event != nil {
			w.recent = append(w.recent, *msg.Event)
			if len(w.recent) > ipc.MaxRecentEvents {
				w.recent = w.recent[len(w.recent)-ipc.MaxRecentEvents:]
			}
		}
	}
}

func (w *watchState) scroll(delta int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.scrollOffset += delta
	if w.scrollOffset < 0 {
		w.scrollOffset = 0
	}
	if maxOff := len(w.recent) - 1; maxOff >= 0 && w.scrollOffset > maxOff {
		w.scrollOffset = maxOff
	} else if len(w.recent) == 0 {
		w.scrollOffset = 0
	}
}

func runWatch(sockPath string, in *os.File, out io.Writer) error {
	if _, err := os.Stat(sockPath); errors.Is(err, os.ErrNotExist) {
		return errors.New("madcap service is not running")
	}

	conn, err := ipc.Dial(sockPath)
	if err != nil {
		return errors.New("madcap service is not running")
	}
	defer conn.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	isTTY := false
	var restoreTerm func()
	if in != nil {
		if origTermios, err := enableRawMode(int(in.Fd())); err == nil {
			isTTY = true
			restoreTerm = func() {
				_ = restoreRawMode(int(in.Fd()), origTermios)
			}
			defer restoreTerm()
		}
	}

	if isTTY {
		_, _ = fmt.Fprint(out, "\x1b[?1049h\x1b[?25l")
		defer fmt.Fprint(out, "\x1b[?25h\x1b[?1049l")
	}

	state := newWatchState()
	redraw := make(chan struct{}, 1)
	triggerRedraw := func() {
		select {
		case redraw <- struct{}{}:
		default:
		}
	}

	// Stream IPC NDJSON messages from the daemon.
	streamDone := make(chan error, 1)
	go func() {
		err := ipc.DecodeStream(conn, func(msg ipc.Message) {
			state.apply(msg)
			triggerRedraw()
		})
		streamDone <- err
	}()

	// Keyboard input loop (q / Ctrl+C / Up / Down / j / k) when attached to a TTY.
	quitCh := make(chan struct{})
	if isTTY {
		go readKeyLoop(in, func(key byte, esc byte) {
			switch {
			case key == 'q' || key == 'Q' || key == 0x03 || key == 0x04:
				close(quitCh)
			case key == 'k' || esc == 'A': // Up arrow
				state.scroll(1)
				triggerRedraw()
			case key == 'j' || esc == 'B': // Down arrow
				state.scroll(-1)
				triggerRedraw()
			}
		})
	}

	renderNow := func() {
		w, h := terminalSize(out)
		frame := renderWatchFrame(state, w, h, isTTY)
		_, _ = io.WriteString(out, frame)
	}

	renderNow()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-quitCh:
			return nil
		case <-streamDone:
			return nil
		case <-redraw:
			renderNow()
		case <-ticker.C:
			renderNow()
		}
	}
}

func renderWatchFrame(state *watchState, width, height int, useANSI bool) string {
	if width < 40 {
		width = 80
	}
	if height < 12 {
		height = 24
	}

	state.mu.Lock()
	q := state.queue
	active := make([]ipc.TransferProgress, 0, len(state.active))
	for _, t := range state.active {
		active = append(active, t)
	}
	recent := append([]ipc.LogEvent(nil), state.recent...)
	scrollOffset := state.scrollOffset
	state.mu.Unlock()

	sort.Slice(active, func(i, j int) bool {
		if active[i].CapID != active[j].CapID {
			return active[i].CapID < active[j].CapID
		}
		return active[i].RelPath < active[j].RelPath
	})

	var b strings.Builder
	if useANSI {
		b.WriteString("\x1b[H\x1b[2J")
	}

	bold := ""
	dim := ""
	cyan := ""
	green := ""
	red := ""
	yellow := ""
	reset := ""
	if useANSI {
		bold = "\x1b[1m"
		dim = "\x1b[2m"
		cyan = "\x1b[36m"
		green = "\x1b[32m"
		red = "\x1b[31m"
		yellow = "\x1b[33m"
		reset = "\x1b[0m"
	}

	b.WriteString(fmt.Sprintf("%smadcap watch%s  %s[q / Ctrl+C: sair | ↑/↓ ou j/k: rolar]%s\n", bold, reset, dim, reset))
	b.WriteString(strings.Repeat("─", minInt(width, 96)) + "\n")

	// Global queue bar.
	barWidth := minInt(maxInt(width-48, 18), 36)
	var globalPct float64
	if q.TotalBytes > 0 {
		globalPct = float64(q.DoneBytes) / float64(q.TotalBytes) * 100
	} else if q.TotalFiles > 0 {
		globalPct = float64(q.DoneFiles) / float64(q.TotalFiles) * 100
	}
	if globalPct > 100 {
		globalPct = 100
	}
	if q.TotalFiles == 0 && len(active) == 0 {
		b.WriteString(fmt.Sprintf("%sFila Global:%s %sOcioso (aguardando alterações...)%s\n\n", bold, reset, dim, reset))
	} else {
		b.WriteString(fmt.Sprintf("%sFila Global:%s %s%s%s %5.1f%%  (%d/%d arquivos | %s / %s)\n\n",
			bold, reset,
			cyan, progressBar(globalPct, barWidth), reset,
			globalPct, q.DoneFiles, q.TotalFiles,
			formatBytes(q.DoneBytes), formatBytes(q.TotalBytes),
		))
	}

	// Active transfers section.
	b.WriteString(fmt.Sprintf("%sTransferências Ativas (%d):%s\n", bold, len(active), reset))
	linesUsed := 6
	if len(active) == 0 {
		b.WriteString(fmt.Sprintf("  %s(nenhuma transferência em andamento)%s\n", dim, reset))
		linesUsed++
	} else {
		maxActive := maxInt((height-10)/2, 2)
		shown := active
		if len(shown) > maxActive {
			shown = shown[:maxActive]
		}
		for _, t := range shown {
			pct := 0.0
			if t.BytesTotal > 0 {
				pct = float64(t.BytesSent) / float64(t.BytesTotal) * 100
				if pct > 100 {
					pct = 100
				}
			}
			b.WriteString(fmt.Sprintf("  %s[%s]%s %s: %s\n", cyan, t.Action, reset, t.CapID, truncateStr(t.RelPath, width-24)))
			b.WriteString(fmt.Sprintf("    %s%s%s %5.1f%%  %s / %s  (%s/s)\n",
				cyan, progressBar(pct, minInt(barWidth, 28)), reset,
				pct, formatBytes(t.BytesSent), formatBytes(t.BytesTotal), formatBytes(int64(t.SpeedBPS)),
			))
			linesUsed += 2
		}
		if len(active) > len(shown) {
			b.WriteString(fmt.Sprintf("  %s... +%d transferência(s) ativa(s)%s\n", dim, len(active)-len(shown), reset))
			linesUsed++
		}
	}

	// Recent events section (scrollable ring buffer up to 50).
	b.WriteString(fmt.Sprintf("\n%sEventos Recentes (%d/%d):%s\n", bold, len(recent), ipc.MaxRecentEvents, reset))
	linesUsed += 2

	availRows := height - linesUsed - 1
	if availRows < 3 {
		availRows = 3
	}

	if len(recent) == 0 {
		b.WriteString(fmt.Sprintf("  %s(nenhum evento registrado ainda)%s\n", dim, reset))
		return b.String()
	}

	end := len(recent) - scrollOffset
	if end < 0 {
		end = 0
	}
	if end > len(recent) {
		end = len(recent)
	}
	start := end - availRows
	if start < 0 {
		start = 0
	}

	for _, ev := range recent[start:end] {
		ts := ev.Timestamp.Format("15:04:05")
		statusTag := fmt.Sprintf("%s[OK]%s", green, reset)
		switch ev.Status {
		case "error":
			statusTag = fmt.Sprintf("%s[ERRO]%s", red, reset)
		case "info":
			statusTag = fmt.Sprintf("%s[INFO]%s", yellow, reset)
		}
		target := ev.Message
		if ev.CapID != "" && ev.RelPath != "" {
			target = fmt.Sprintf("%s: %s", ev.CapID, ev.RelPath)
			if ev.Message != "" {
				target += " — " + ev.Message
			}
		}
		line := fmt.Sprintf("  %s%s%s %s %-10s %s", dim, ts, reset, statusTag, "["+ev.Action+"]", truncateStr(target, width-32))
		b.WriteString(line + "\n")
	}

	if scrollOffset > 0 {
		b.WriteString(fmt.Sprintf("  %s-- rolado %d linha(s) acima (pressione ↓ ou j para acompanhar ao vivo) --%s\n", dim, scrollOffset, reset))
	}

	return b.String()
}

func progressBar(pct float64, width int) string {
	if width < 4 {
		width = 4
	}
	if pct < 0 {
		pct = 0
	}
	if pct > 100 {
		pct = 100
	}
	filled := int((pct / 100.0) * float64(width))
	if filled > width {
		filled = width
	}
	return "[" + strings.Repeat("█", filled) + strings.Repeat("░", width-filled) + "]"
}

func truncateStr(s string, maxLen int) string {
	if maxLen <= 4 || len(s) <= maxLen {
		return s
	}
	return "…" + s[len(s)-(maxLen-1):]
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func enableRawMode(fd int) (*unix.Termios, error) {
	orig, err := unix.IoctlGetTermios(fd, unix.TCGETS)
	if err != nil {
		return nil, err
	}
	raw := *orig
	raw.Lflag &^= unix.ECHO | unix.ICANON | unix.ISIG
	raw.Cc[unix.VMIN] = 1
	raw.Cc[unix.VTIME] = 0
	if err := unix.IoctlSetTermios(fd, unix.TCSETS, &raw); err != nil {
		return nil, err
	}
	return orig, nil
}

func restoreRawMode(fd int, orig *unix.Termios) error {
	if orig == nil {
		return nil
	}
	return unix.IoctlSetTermios(fd, unix.TCSETS, orig)
}

func terminalSize(out io.Writer) (int, int) {
	if f, ok := out.(*os.File); ok {
		if ws, err := unix.IoctlGetWinsize(int(f.Fd()), unix.TIOCGWINSZ); err == nil && ws.Col > 0 && ws.Row > 0 {
			return int(ws.Col), int(ws.Row)
		}
	}
	return 80, 24
}

func readKeyLoop(in *os.File, onKey func(key byte, esc byte)) {
	buf := make([]byte, 8)
	for {
		n, err := in.Read(buf)
		if err != nil || n == 0 {
			return
		}
		if n >= 3 && buf[0] == 0x1b && buf[1] == '[' {
			onKey(0, buf[2])
			continue
		}
		onKey(buf[0], 0)
		if buf[0] == 'q' || buf[0] == 'Q' || buf[0] == 0x03 || buf[0] == 0x04 {
			return
		}
	}
}
