package wal

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWALReplayAndTornTailRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, err := NewFileWAL(path, true)
	if err != nil {
		t.Fatalf("NewFileWAL: %v", err)
	}
	lsn1, err := w.Append("SAGA_CREATED", "sg_1", map[string]string{"mode": "PvP"})
	if err != nil || lsn1 != 1 {
		t.Fatalf("append 1 failed: lsn=%d err=%v", lsn1, err)
	}
	lsn2, err := w.Append("SAGA_TRANSITION", "sg_1", map[string]string{"to": "LOCKING_LEG_A"})
	if err != nil || lsn2 != 2 {
		t.Fatalf("append 2 failed: lsn=%d err=%v", lsn2, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Simulate SIGKILL torn write (partial JSON with no trailing newline).
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	torn := []byte(`{"lsn":3,"ts":"2026-12-28T15:00:00Z","type":"PARTIAL`)
	if _, err := f.Write(torn); err != nil {
		t.Fatalf("write torn: %v", err)
	}
	_ = f.Close()

	w2, err := NewFileWAL(path, true)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()

	recs, stats, err := w2.Replay()
	if err != nil {
		t.Fatalf("Replay failed on torn tail: %v", err)
	}
	if len(recs) != 2 || stats.LastLSN != 2 || stats.TruncatedTailBytes != int64(len(torn)) {
		t.Fatalf("unexpected replay result: len=%d stats=%+v", len(recs), stats)
	}

	// Append after repair must resume monotonically at LSN 3.
	lsn3, err := w2.Append("SAGA_TRANSITION", "sg_1", map[string]string{"to": "LEG_A_LOCKED"})
	if err != nil || lsn3 != 3 {
		t.Fatalf("expected LSN 3 after recovery, got %d (err=%v)", lsn3, err)
	}
}

func TestWALMidLogCorruptionFails(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt.wal")

	w, err := NewFileWAL(path, true)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Append("EVT", "sg_1", map[string]string{"step": "1"})
	_, _ = w.Append("EVT", "sg_1", map[string]string{"step": "2"})
	_, _ = w.Append("EVT", "sg_1", map[string]string{"step": "3"})
	_ = w.Close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside the first committed record.
	idx := bytes.Index(data, []byte(`"step":"1"`))
	if idx < 0 {
		t.Fatal("marker not found")
	}
	data[idx+8] = '9'
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	w2, _ := NewFileWAL(path, true)
	defer w2.Close()
	if _, _, err := w2.Replay(); !errors.Is(err, ErrWALCorrupted) {
		t.Fatalf("expected ErrWALCorrupted for mid-log corruption, got %v", err)
	}
}

func TestWALCorruptedTailWithNewlineTruncates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "badtail.wal")
	w, _ := NewFileWAL(path, true)
	_, _ = w.Append("EVT", "sg_1", map[string]string{"ok": "yes"})
	_ = w.Close()

	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	badLine := []byte(`{"lsn":2,"ts":"2026-12-28T00:00:00Z","type":"BAD","payload":{},"crc32":12345}` + "\n")
	_, _ = f.Write(badLine)
	_ = f.Close()

	w2, _ := NewFileWAL(path, true)
	defer w2.Close()
	recs, stats, err := w2.Replay()
	if err != nil {
		t.Fatalf("expected tail CRC error to truncate cleanly, got %v", err)
	}
	if len(recs) != 1 || stats.TruncatedTailBytes != int64(len(badLine)) {
		t.Fatalf("unexpected stats: len=%d stats=%+v", len(recs), stats)
	}
}

func TestWALAtomicSnapshot(t *testing.T) {
	dir := t.TempDir()
	w, _ := NewFileWAL(filepath.Join(dir, "snap.wal"), false)
	defer w.Close()

	payload := json.RawMessage(`{"sagas":42}`)
	if err := w.SaveSnapshot(100, payload); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	lsn, got, err := w.LoadSnapshot()
	if err != nil || lsn != 100 || !bytes.Equal(got, payload) {
		t.Fatalf("LoadSnapshot mismatch: lsn=%d data=%s err=%v", lsn, string(got), err)
	}
}

func BenchmarkWALReplay1000Events(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "bench.wal")
	w, err := NewFileWAL(path, false)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		if _, err := w.Append("SAGA_TRANSITION", "sg_bench", map[string]int{"step": i}); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := w.Replay(); err != nil {
			b.Fatal(err)
		}
	}
}
