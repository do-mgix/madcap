package ipc

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestIPCServerBroadcastAndNDJSONSerialization(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "daemon.sock")
	srv, err := NewServer(sockPath)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	defer srv.Close()

	// Seed one event before client connects to verify initial snapshot delivery.
	srv.RecordEvent(LogEvent{
		Action:  "info",
		Status:  "info",
		Message: "daemon iniciado",
	})

	conn, err := Dial(sockPath)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	msgs := make(chan Message, 32)
	go func() {
		_ = DecodeStream(conn, func(m Message) {
			msgs <- m
		})
	}()

	// 1. Expect initial snapshot containing the seeded event.
	select {
	case snap := <-msgs:
		if snap.Type != "snapshot" {
			t.Fatalf("first message type = %q; want snapshot", snap.Type)
		}
		if len(snap.Recent) != 1 || snap.Recent[0].Message != "daemon iniciado" {
			t.Fatalf("unexpected snapshot recent events: %+v", snap.Recent)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial snapshot")
	}

	// 2. Trigger transfer lifecycle and confirm live broadcast frames arrive.
	id := srv.StartTransfer("cap1", "videos/demo.mp4", "upload", 1000)
	time.Sleep(15 * time.Millisecond)
	srv.UpdateTransfer(id, 400, 1000)
	srv.FinishTransfer(id, "ok", "sincronizado")

	gotTransferUpdate := false
	gotDoneTransfer := false
	gotEvent := false

	deadline := time.After(2 * time.Second)
	for !(gotTransferUpdate && gotDoneTransfer && gotEvent) {
		select {
		case m := <-msgs:
			if m.Type == "transfer" && m.Transfer != nil {
				if m.Transfer.BytesSent == 400 && m.Transfer.BytesTotal == 1000 && !m.Transfer.Done {
					gotTransferUpdate = true
					if m.Transfer.SpeedBPS <= 0 {
						t.Errorf("expected positive SpeedBPS, got %v", m.Transfer.SpeedBPS)
					}
				}
				if m.Transfer.Done && m.Transfer.CapID == "cap1" && m.Transfer.RelPath == "videos/demo.mp4" {
					gotDoneTransfer = true
				}
			}
			if m.Type == "event" && m.Event != nil {
				if m.Event.Status == "ok" && m.Event.Action == "upload" && m.Event.RelPath == "videos/demo.mp4" {
					gotEvent = true
					if m.Queue == nil || m.Queue.DoneFiles != 1 || m.Queue.TotalFiles != 1 || m.Queue.DoneBytes != 1000 {
						t.Errorf("unexpected queue state on finish: %+v", m.Queue)
					}
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for broadcast messages (update=%v, done=%v, event=%v)",
				gotTransferUpdate, gotDoneTransfer, gotEvent)
		}
	}
}

func TestIPCRingBufferBoundedAt50Events(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "ring.sock")
	srv, err := NewServer(sockPath)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	defer srv.Close()

	for i := 1; i <= 75; i++ {
		srv.RecordEvent(LogEvent{
			Action:  "upload",
			Status:  "ok",
			Message: fmt.Sprintf("ev-%d", i),
		})
	}

	snap := srv.Snapshot()
	if len(snap.Recent) != MaxRecentEvents {
		t.Fatalf("ring buffer len = %d; want %d", len(snap.Recent), MaxRecentEvents)
	}
	if snap.Recent[0].Message != "ev-26" {
		t.Errorf("oldest retained event = %q; want ev-26", snap.Recent[0].Message)
	}
	if snap.Recent[len(snap.Recent)-1].Message != "ev-75" {
		t.Errorf("newest retained event = %q; want ev-75", snap.Recent[len(snap.Recent)-1].Message)
	}
}
