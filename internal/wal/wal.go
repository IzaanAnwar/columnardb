// Package wal is the write-ahead log for rows that are not yet in a
// segment. It is what lets small inserts be durable without producing small
// files: rows accumulate in memory and in the log, and only become a
// segment once there are enough of them.
//
// A log file is a sequence of records: length uint32 | crc32c uint32 |
// payload. A crash can leave a torn last record; replay stops there.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	fileSuffix   = ".wal"
	recordHeader = 8
	// maxRecord rejects corrupt lengths before allocating for them.
	maxRecord = 1 << 31
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Writer appends records to one log file.
type Writer struct {
	f    *os.File
	seq  uint64
	buf  []byte
	size int64
}

// Path returns the file name of log seq in dir.
func Path(dir string, seq uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", seq, fileSuffix))
}

// Create starts log seq in dir, truncating any leftover with that number.
func Create(dir string, seq uint64) (*Writer, error) {
	f, err := os.OpenFile(Path(dir, seq), os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: create: %w", err)
	}
	return &Writer{f: f, seq: seq}, nil
}

// OpenAppend reopens log seq after replay, cutting it at validBytes so a
// torn tail is dropped before new records follow it.
func OpenAppend(dir string, seq uint64, validBytes int64) (*Writer, error) {
	path := Path(dir, seq)
	if err := os.Truncate(path, validBytes); err != nil {
		return nil, fmt.Errorf("wal: truncate torn tail: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: open: %w", err)
	}
	return &Writer{f: f, seq: seq, size: validBytes}, nil
}

// Seq returns the log's sequence number.
func (w *Writer) Seq() uint64 { return w.seq }

// Size returns the bytes written so far.
func (w *Writer) Size() int64 { return w.size }

// Append writes one record with a single write call, and fsyncs it when
// sync is set.
func (w *Writer) Append(payload []byte, sync bool) error {
	n := recordHeader + len(payload)
	if cap(w.buf) < n {
		w.buf = make([]byte, n)
	}
	b := w.buf[:n]
	binary.LittleEndian.PutUint32(b, uint32(len(payload)))
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(payload, castagnoli))
	copy(b[recordHeader:], payload)
	if _, err := w.f.Write(b); err != nil {
		return fmt.Errorf("wal: append: %w", err)
	}
	w.size += int64(n)
	if sync {
		return w.Sync()
	}
	return nil
}

// Sync makes every appended record durable.
func (w *Writer) Sync() error {
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}
	return nil
}

// Close closes the file.
func (w *Writer) Close() error { return w.f.Close() }

// Replay calls fn with each intact record of log file path, in order. It
// returns the length of the intact prefix; anything after it is a torn or
// corrupt tail.
func Replay(path string, fn func(payload []byte) error) (validBytes int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("wal: open for replay: %w", err)
	}
	defer f.Close()
	var hdr [recordHeader]byte
	var payload []byte
	for {
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			return validBytes, nil
		}
		n := binary.LittleEndian.Uint32(hdr[:])
		if n > maxRecord {
			return validBytes, nil
		}
		if cap(payload) < int(n) {
			payload = make([]byte, n)
		}
		payload = payload[:n]
		if _, err := io.ReadFull(f, payload); err != nil {
			return validBytes, nil
		}
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(hdr[4:]) {
			return validBytes, nil
		}
		if err := fn(payload); err != nil {
			return validBytes, err
		}
		validBytes += int64(recordHeader + n)
	}
}

// List returns the sequence numbers of the logs in dir, ascending.
func List(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("wal: list: %w", err)
	}
	var seqs []uint64
	for _, e := range entries {
		name, ok := strings.CutSuffix(e.Name(), fileSuffix)
		if !ok {
			continue
		}
		if seq, err := strconv.ParseUint(name, 10, 64); err == nil {
			seqs = append(seqs, seq)
		}
	}
	slices.Sort(seqs)
	return seqs, nil
}
