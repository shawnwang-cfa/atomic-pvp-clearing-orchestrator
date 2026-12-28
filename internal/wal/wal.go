// Package wal implements a crash-safe, CRC32-checksummed, append-only
// Write-Ahead Log with automatic torn-tail truncation recovery and atomic
// snapshot persistence.
package wal

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// ErrWALCorrupted indicates non-tail corruption inside the committed WAL body.
var ErrWALCorrupted = errors.New("wal: corrupted record in committed log body")

// Record represents a single durable event frame persisted to the WAL.
type Record struct {
	LSN       uint64          `json:"lsn"`
	Timestamp time.Time       `json:"ts"`
	EventType string          `json:"type"`
	SagaID    string          `json:"saga_id,omitempty"`
	Payload   json.RawMessage `json:"payload"`
	CRC32     uint32          `json:"crc32"`
}

// ReplayStats reports diagnostics collected during WAL recovery.
type ReplayStats struct {
	RecordsReplayed    int   `json:"records_replayed"`
	LastLSN            uint64 `json:"last_lsn"`
	TruncatedTailBytes int64 `json:"truncated_tail_bytes"`
}

// WAL provides durable append-only event storage backed by disk or memory.
type WAL struct {
	mu          sync.Mutex
	file        *os.File
	path        string
	snapPath    string
	syncOnWrite bool
	memoryOnly  bool
	nextLSN     uint64
	memRecords  []Record
	memSnapLSN  uint64
	memSnapData []byte
	closed      bool
}

// NewFileWAL opens (or creates) a disk-backed WAL at path.
// When syncOnWrite is true, every Append invokes fsync before returning.
func NewFileWAL(path string, syncOnWrite bool) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("wal: mkdir: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: open: %w", err)
	}
	return &WAL{
		file:        f,
		path:        path,
		snapPath:    path + ".snap",
		syncOnWrite: syncOnWrite,
		nextLSN:     1,
	}, nil
}

// NewMemoryWAL constructs an in-memory WAL for high-throughput benchmarks and
// unit tests that do not require filesystem persistence.
func NewMemoryWAL() *WAL {
	return &WAL{
		memoryOnly: true,
		nextLSN:    1,
	}
}

// computeRecordCRC computes CRC32-IEEE over the canonical record fields
// excluding the CRC32 field itself.
func computeRecordCRC(r Record) uint32 {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "%d|%s|%s|%s|", r.LSN, r.Timestamp.UTC().Format(time.RFC3339Nano), r.EventType, r.SagaID)
	buf.Write(r.Payload)
	return crc32.ChecksumIEEE(buf.Bytes())
}

// Append durably records an event with a monotonically increasing LSN and CRC32.
func (w *WAL) Append(eventType, sagaID string, payload any) (uint64, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("wal: marshal payload: %w", err)
	}
	return w.AppendAt(eventType, sagaID, raw, time.Now().UTC())
}

// AppendAt appends an already-serialized payload with an explicit UTC timestamp.
func (w *WAL) AppendAt(eventType, sagaID string, rawPayload json.RawMessage, ts time.Time) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, errors.New("wal: closed")
	}

	if len(rawPayload) == 0 {
		rawPayload = json.RawMessage("null")
	}
	rec := Record{
		LSN:       w.nextLSN,
		Timestamp: ts.UTC(),
		EventType: eventType,
		SagaID:    sagaID,
		Payload:   append(json.RawMessage(nil), rawPayload...),
	}
	rec.CRC32 = computeRecordCRC(rec)

	if w.memoryOnly {
		w.memRecords = append(w.memRecords, rec)
		w.nextLSN++
		return rec.LSN, nil
	}

	line, err := json.Marshal(rec)
	if err != nil {
		return 0, fmt.Errorf("wal: marshal record: %w", err)
	}
	line = append(line, '\n')

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return 0, fmt.Errorf("wal: seek end: %w", err)
	}
	if _, err := w.file.Write(line); err != nil {
		return 0, fmt.Errorf("wal: write: %w", err)
	}
	if w.syncOnWrite {
		if err := w.file.Sync(); err != nil {
			return 0, fmt.Errorf("wal: fsync: %w", err)
		}
	}
	w.nextLSN++
	return rec.LSN, nil
}

// LastLSN returns the highest committed LSN (0 if empty).
func (w *WAL) LastLSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.nextLSN <= 1 {
		return 0
	}
	return w.nextLSN - 1
}

// Replay scans the entire WAL from offset 0, validates every CRC32 checksum,
// and repairs a torn/corrupted final tail frame (simulating SIGKILL mid-write).
// Non-tail corruption returns ErrWALCorrupted.
func (w *WAL) Replay() ([]Record, ReplayStats, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ReplayStats{}, errors.New("wal: closed")
	}

	if w.memoryOnly {
		out := make([]Record, len(w.memRecords))
		copy(out, w.memRecords)
		stats := ReplayStats{RecordsReplayed: len(out)}
		if len(out) > 0 {
			stats.LastLSN = out[len(out)-1].LSN
			w.nextLSN = stats.LastLSN + 1
		}
		return out, stats, nil
	}

	info, err := w.file.Stat()
	if err != nil {
		return nil, ReplayStats{}, fmt.Errorf("wal: stat: %w", err)
	}
	fileSize := info.Size()
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, ReplayStats{}, fmt.Errorf("wal: seek start: %w", err)
	}

	reader := bufio.NewReader(w.file)
	var records []Record
	var offset int64
	var validEnd int64
	var lastLSN uint64
	var truncated int64

	for {
		lineStart := offset
		line, err := reader.ReadBytes('\n')
		if len(line) == 0 && err == io.EOF {
			break
		}
		if err != nil && err != io.EOF {
			return nil, ReplayStats{}, fmt.Errorf("wal: read: %w", err)
		}
		offset += int64(len(line))

		isEOF := err == io.EOF || offset >= fileSize
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			if isEOF {
				validEnd = offset
				break
			}
			continue
		}

		// A line missing its trailing newline at EOF is a classic torn tail write.
		if line[len(line)-1] != '\n' {
			if !isEOF {
				return nil, ReplayStats{}, fmt.Errorf("%w: missing newline at offset %d", ErrWALCorrupted, lineStart)
			}
			truncated = fileSize - lineStart
			validEnd = lineStart
			break
		}

		var rec Record
		uerr := json.Unmarshal(trimmed, &rec)
		crcOK := uerr == nil && computeRecordCRC(rec) == rec.CRC32
		if !crcOK {
			if isEOF {
				// Final frame torn or partially corrupted during crash -> truncate back.
				truncated = fileSize - lineStart
				validEnd = lineStart
				break
			}
			return nil, ReplayStats{}, fmt.Errorf("%w: offset=%d lsn=%d", ErrWALCorrupted, lineStart, rec.LSN)
		}

		records = append(records, rec)
		validEnd = offset
		if rec.LSN > lastLSN {
			lastLSN = rec.LSN
		}
		if err == io.EOF {
			break
		}
	}

	if truncated > 0 {
		if err := w.file.Truncate(validEnd); err != nil {
			return nil, ReplayStats{}, fmt.Errorf("wal: truncate torn tail: %w", err)
		}
		if err := w.file.Sync(); err != nil {
			return nil, ReplayStats{}, fmt.Errorf("wal: fsync after truncate: %w", err)
		}
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return nil, ReplayStats{}, fmt.Errorf("wal: seek end after replay: %w", err)
	}
	w.nextLSN = lastLSN + 1

	return records, ReplayStats{
		RecordsReplayed:    len(records),
		LastLSN:            lastLSN,
		TruncatedTailBytes: truncated,
	}, nil
}

type snapshotEnvelope struct {
	LSN  uint64          `json:"lsn"`
	Data json.RawMessage `json:"data"`
	CRC  uint32          `json:"crc32"`
}

// SaveSnapshot atomically writes a checkpoint snapshot via temp file + rename.
func (w *WAL) SaveSnapshot(lsn uint64, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.memoryOnly {
		w.memSnapLSN = lsn
		w.memSnapData = append([]byte(nil), data...)
		return nil
	}

	env := snapshotEnvelope{
		LSN:  lsn,
		Data: append(json.RawMessage(nil), data...),
		CRC:  crc32.ChecksumIEEE(data),
	}
	encoded, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("wal: marshal snapshot: %w", err)
	}
	tmp := w.snapPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("wal: open snapshot tmp: %w", err)
	}
	if _, err := f.Write(encoded); err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: write snapshot tmp: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("wal: sync snapshot tmp: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("wal: close snapshot tmp: %w", err)
	}
	if err := os.Rename(tmp, w.snapPath); err != nil {
		return fmt.Errorf("wal: rename snapshot: %w", err)
	}
	return nil
}

// LoadSnapshot reads and verifies the most recent atomic checkpoint snapshot.
// Returns (0, nil, nil) if no snapshot exists yet.
func (w *WAL) LoadSnapshot() (uint64, []byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.memoryOnly {
		if len(w.memSnapData) == 0 {
			return 0, nil, nil
		}
		return w.memSnapLSN, append([]byte(nil), w.memSnapData...), nil
	}
	raw, err := os.ReadFile(w.snapPath)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil, nil
	}
	if err != nil {
		return 0, nil, fmt.Errorf("wal: read snapshot: %w", err)
	}
	var env snapshotEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return 0, nil, fmt.Errorf("%w: invalid snapshot json: %v", ErrWALCorrupted, err)
	}
	if crc32.ChecksumIEEE(env.Data) != env.CRC {
		return 0, nil, fmt.Errorf("%w: snapshot crc mismatch", ErrWALCorrupted)
	}
	return env.LSN, env.Data, nil
}

// Close closes the underlying WAL file handle.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.file != nil {
		return w.file.Close()
	}
	return nil
}
