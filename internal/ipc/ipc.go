package ipc

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// MaxRecentEvents caps the in-memory ring buffer so daemon RSS stays bounded.
const MaxRecentEvents = 50

// QueueState describes global queue progress across all watched Caps.
type QueueState struct {
	TotalFiles int   `json:"total_files"`
	DoneFiles  int   `json:"done_files"`
	TotalBytes int64 `json:"total_bytes"`
	DoneBytes  int64 `json:"done_bytes"`
}

// TransferProgress represents a single active or just-finished file transfer.
type TransferProgress struct {
	ID         string  `json:"id"`
	CapID      string  `json:"cap_id"`
	RelPath    string  `json:"rel_path"`
	Action     string  `json:"action"` // "upload", "download", "parallel"
	BytesSent  int64   `json:"bytes_sent"`
	BytesTotal int64   `json:"bytes_total"`
	SpeedBPS   float64 `json:"speed_bps"`
	Done       bool    `json:"done,omitempty"`
}

// LogEvent represents a completed operation, info note, or error in the ring buffer.
type LogEvent struct {
	Timestamp time.Time `json:"timestamp"`
	CapID     string    `json:"cap_id,omitempty"`
	RelPath   string    `json:"rel_path,omitempty"`
	Action    string    `json:"action"`
	Status    string    `json:"status"` // "ok", "error", "info"
	Bytes     int64     `json:"bytes,omitempty"`
	Message   string    `json:"message"`
}

// Message is the NDJSON envelope sent over the Unix Domain Socket.
type Message struct {
	Type      string             `json:"type"` // "snapshot", "queue", "transfer", "event"
	Queue     *QueueState        `json:"queue,omitempty"`
	Transfer  *TransferProgress  `json:"transfer,omitempty"`
	Transfers []TransferProgress `json:"transfers,omitempty"`
	Event     *LogEvent          `json:"event,omitempty"`
	Recent    []LogEvent         `json:"recent,omitempty"`
}

type activeTransfer struct {
	start    time.Time
	progress TransferProgress
}

type clientConn struct {
	conn net.Conn
	send chan []byte
}

// Server serves real-time NDJSON progress events to `madcap watch` clients over a Unix socket.
type Server struct {
	socketPath string
	listener   net.Listener

	mu          sync.Mutex
	closed      bool
	queue       QueueState
	active      map[string]*activeTransfer
	recent      [MaxRecentEvents]LogEvent
	recentHead  int // next write index
	recentCount int
	clients     map[*clientConn]struct{}

	seq atomic.Uint64
	wg  sync.WaitGroup
}

// NewServer creates and starts listening on a Unix Domain Socket at socketPath.
func NewServer(socketPath string) (*Server, error) {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o700); err != nil {
		return nil, fmt.Errorf("create socket parent dir: %w", err)
	}
	// Remove stale socket file left over from an abrupt exit.
	if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("remove stale socket %s: %w", socketPath, err)
	}

	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("listen unix socket %s: %w", socketPath, err)
	}
	_ = os.Chmod(socketPath, 0o600)

	s := &Server{
		socketPath: socketPath,
		listener:   ln,
		active:     make(map[string]*activeTransfer),
		clients:    make(map[*clientConn]struct{}),
	}

	s.wg.Add(1)
	go s.acceptLoop()
	return s, nil
}

// SocketPath returns the path of the Unix Domain Socket.
func (s *Server) SocketPath() string {
	if s == nil {
		return ""
	}
	return s.socketPath
}

// Close stops accepting clients, closes active connections, and removes the socket file.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	clients := make([]*clientConn, 0, len(s.clients))
	for c := range s.clients {
		clients = append(clients, c)
	}
	s.clients = make(map[*clientConn]struct{})
	s.mu.Unlock()

	err := s.listener.Close()
	for _, c := range clients {
		_ = c.conn.Close()
		close(c.send)
	}
	s.wg.Wait()
	_ = os.Remove(s.socketPath)
	return err
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.handleClient(conn)
	}
}

func (s *Server) handleClient(conn net.Conn) {
	c := &clientConn{
		conn: conn,
		send: make(chan []byte, 64),
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}
	snap := s.snapshotLocked()
	s.clients[c] = struct{}{}
	s.mu.Unlock()

	if data, err := encodeLine(snap); err == nil {
		select {
		case c.send <- data:
		default:
		}
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() {
			s.removeClient(c)
			_ = conn.Close()
		}()
		for line := range c.send {
			_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if _, err := conn.Write(line); err != nil {
				return
			}
		}
	}()

	// Drain client reads so disconnect/EOF closes the client promptly even while daemon is idle.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		buf := make([]byte, 64)
		for {
			if _, err := conn.Read(buf); err != nil {
				s.removeClient(c)
				_ = conn.Close()
				return
			}
		}
	}()
}

func (s *Server) removeClient(c *clientConn) {
	s.mu.Lock()
	if _, ok := s.clients[c]; ok {
		delete(s.clients, c)
		close(c.send)
	}
	s.mu.Unlock()
}

// StartTransfer registers a new in-flight file transfer and broadcasts its initial state.
func (s *Server) StartTransfer(capID, relPath, action string, bytesTotal int64) string {
	if s == nil {
		return ""
	}
	if bytesTotal < 0 {
		bytesTotal = 0
	}
	id := strconv.FormatUint(s.seq.Add(1), 10)

	s.mu.Lock()
	if len(s.active) == 0 && s.queue.TotalFiles > 0 && s.queue.DoneFiles >= s.queue.TotalFiles {
		s.queue = QueueState{}
	}
	s.queue.TotalFiles++
	s.queue.TotalBytes += bytesTotal

	tp := TransferProgress{
		ID:         id,
		CapID:      capID,
		RelPath:    relPath,
		Action:     action,
		BytesSent:  0,
		BytesTotal: bytesTotal,
		SpeedBPS:   0,
	}
	s.active[id] = &activeTransfer{
		start:    time.Now(),
		progress: tp,
	}
	q := s.queue
	hasClients := len(s.clients) > 0
	s.mu.Unlock()

	if hasClients {
		s.broadcast(Message{
			Type:     "transfer",
			Queue:    &q,
			Transfer: &tp,
		})
	}
	return id
}

// UpdateTransfer updates live byte progress and transfer speed for an in-flight transfer.
func (s *Server) UpdateTransfer(id string, bytesSent, bytesTotal int64) {
	if s == nil || id == "" {
		return
	}

	s.mu.Lock()
	at, ok := s.active[id]
	if !ok {
		s.mu.Unlock()
		return
	}
	if bytesTotal > at.progress.BytesTotal {
		s.queue.TotalBytes += bytesTotal - at.progress.BytesTotal
		at.progress.BytesTotal = bytesTotal
	}
	if bytesSent > at.progress.BytesSent {
		s.queue.DoneBytes += bytesSent - at.progress.BytesSent
		at.progress.BytesSent = bytesSent
	}
	if elapsed := time.Since(at.start).Seconds(); elapsed > 0 {
		at.progress.SpeedBPS = float64(at.progress.BytesSent) / elapsed
	}
	tp := at.progress
	q := s.queue
	hasClients := len(s.clients) > 0
	s.mu.Unlock()

	if hasClients {
		s.broadcast(Message{
			Type:     "transfer",
			Queue:    &q,
			Transfer: &tp,
		})
	}
}

// FinishTransfer completes an active transfer, appends a LogEvent to the ring buffer, and broadcasts updates.
func (s *Server) FinishTransfer(id, status, message string) {
	if s == nil || id == "" {
		return
	}

	s.mu.Lock()
	at, ok := s.active[id]
	if !ok {
		s.mu.Unlock()
		return
	}
	delete(s.active, id)

	if status == "ok" && at.progress.BytesTotal > at.progress.BytesSent {
		s.queue.DoneBytes += at.progress.BytesTotal - at.progress.BytesSent
		at.progress.BytesSent = at.progress.BytesTotal
	}
	if elapsed := time.Since(at.start).Seconds(); elapsed > 0 && at.progress.BytesSent > 0 {
		at.progress.SpeedBPS = float64(at.progress.BytesSent) / elapsed
	}
	at.progress.Done = true
	s.queue.DoneFiles++

	ev := LogEvent{
		Timestamp: time.Now(),
		CapID:     at.progress.CapID,
		RelPath:   at.progress.RelPath,
		Action:    at.progress.Action,
		Status:    status,
		Bytes:     at.progress.BytesTotal,
		Message:   message,
	}
	s.pushRecentLocked(ev)

	tp := at.progress
	q := s.queue
	hasClients := len(s.clients) > 0
	s.mu.Unlock()

	if hasClients {
		s.broadcast(Message{
			Type:     "transfer",
			Queue:    &q,
			Transfer: &tp,
		})
		s.broadcast(Message{
			Type:  "event",
			Queue: &q,
			Event: &ev,
		})
	}
}

// RecordEvent appends a standalone event (e.g. daemon reload, cleanup, error) to the 50-event ring buffer.
func (s *Server) RecordEvent(ev LogEvent) {
	if s == nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now()
	}

	s.mu.Lock()
	s.pushRecentLocked(ev)
	q := s.queue
	hasClients := len(s.clients) > 0
	s.mu.Unlock()

	if hasClients {
		s.broadcast(Message{
			Type:  "event",
			Queue: &q,
			Event: &ev,
		})
	}
}

// Snapshot returns a point-in-time snapshot of queue stats, active transfers, and recent events.
func (s *Server) Snapshot() Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotLocked()
}

func (s *Server) pushRecentLocked(ev LogEvent) {
	s.recent[s.recentHead] = ev
	s.recentHead = (s.recentHead + 1) % MaxRecentEvents
	if s.recentCount < MaxRecentEvents {
		s.recentCount++
	}
}

func (s *Server) snapshotLocked() Message {
	q := s.queue

	transfers := make([]TransferProgress, 0, len(s.active))
	for _, at := range s.active {
		transfers = append(transfers, at.progress)
	}
	sort.Slice(transfers, func(i, j int) bool {
		if transfers[i].CapID != transfers[j].CapID {
			return transfers[i].CapID < transfers[j].CapID
		}
		return transfers[i].RelPath < transfers[j].RelPath
	})

	recent := make([]LogEvent, 0, s.recentCount)
	start := 0
	if s.recentCount == MaxRecentEvents {
		start = s.recentHead
	}
	for i := 0; i < s.recentCount; i++ {
		idx := (start + i) % MaxRecentEvents
		recent = append(recent, s.recent[idx])
	}

	return Message{
		Type:      "snapshot",
		Queue:     &q,
		Transfers: transfers,
		Recent:    recent,
	}
}

func (s *Server) broadcast(msg Message) {
	line, err := encodeLine(msg)
	if err != nil {
		return
	}

	s.mu.Lock()
	for c := range s.clients {
		select {
		case c.send <- line:
		default:
			// Drop frame for slow client to protect daemon memory and latency.
		}
	}
	s.mu.Unlock()
}

func encodeLine(msg Message) ([]byte, error) {
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

// Dial connects to the daemon Unix Domain Socket.
func Dial(socketPath string) (net.Conn, error) {
	return net.DialTimeout("unix", socketPath, 2*time.Second)
}

// DecodeStream reads NDJSON messages from r until EOF or error.
func DecodeStream(r io.Reader, onMsg func(Message)) error {
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 0, 16*1024)
	scanner.Buffer(buf, 256*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var msg Message
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}
		if onMsg != nil {
			onMsg(msg)
		}
	}
	return scanner.Err()
}
