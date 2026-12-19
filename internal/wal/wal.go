// Package wal is the write-ahead log for rows that are not yet in a
// segment. It is what lets small inserts be durable without producing small
// files: rows accumulate in memory and in the log, and only become a
// segment once there are enough of them.
//
// A log file is a sequence of records: length uint32 | crc32c of the
// length uint32 | crc32c of the payload uint32 | payload, with a non-empty
// payload. A crash can leave a torn last record; replay stops there. A
// damaged record with intact data after it is corruption, never silently
// cut off. The length has its own checksum so that a damaged one is told
// apart from a record the crash cut short.
package wal

import (
	"bufio"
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

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
)

const (
	fileSuffix   = ".wal"
	recordHeader = 12
	// MaxRecord bounds one record, for the writer and the reader alike.
	MaxRecord = 1 << 30
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// file is written at explicit offsets, never in append mode: Windows
// emulates append mode with an access right that cannot cut a partial
// record off, and an explicit offset puts the next record right after the
// last good one whatever a failed write left behind.
type file interface {
	io.WriterAt
	Truncate(size int64) error
	Sync() error
	Close() error
}

// Writer appends records to one log file.
type Writer struct {
	f    file
	seq  uint64
	buf  []byte
	size int64
	// err is set when a failed append could not be undone; the log may
	// then hold a partial record that would hide every later one.
	err error
}

// Path returns the file name of log seq in dir.
func Path(dir string, seq uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", seq, fileSuffix))
}

// Create starts log seq in dir, truncating any leftover with that number,
// and puts a barrier after its directory entry: the entry reaches the disk
// before any later write, so before a manifest that retires the previous
// log, and is durable by the time a later Sync returns.
func Create(dir string, seq uint64) (*Writer, error) {
	f, err := os.OpenFile(Path(dir, seq), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: create: %w", err)
	}
	if err := fsutil.OrderDir(dir); err != nil {
		_ = f.Close()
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
	f, err := os.OpenFile(path, os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: open: %w", err)
	}
	return &Writer{f: f, seq: seq, size: validBytes}, nil
}

// Seq returns the log's sequence number.
func (w *Writer) Seq() uint64 { return w.seq }

// Size returns the bytes written so far.
func (w *Writer) Size() int64 { return w.size }

// Err returns the error that made the writer refuse appends, or nil. Such
// a log may hold a partial record even when Size is zero.
func (w *Writer) Err() error { return w.err }

// Append writes one record with a single write call, and fsyncs it when
// sync is set. If the write fails, the partial record is cut off so the
// next append is still recoverable; if that fails too, the writer refuses
// further appends.
func (w *Writer) Append(payload []byte, sync bool) error {
	if w.err != nil {
		return w.err
	}
	if len(payload) == 0 || len(payload) > MaxRecord {
		return fmt.Errorf("wal: record of %d bytes, want 1 to %d", len(payload), MaxRecord)
	}
	n := recordHeader + len(payload)
	if cap(w.buf) < n {
		w.buf = make([]byte, n)
	}
	b := w.buf[:n]
	binary.LittleEndian.PutUint32(b, uint32(len(payload)))
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(b[:4], castagnoli))
	binary.LittleEndian.PutUint32(b[8:], crc32.Checksum(payload, castagnoli))
	copy(b[recordHeader:], payload)
	if _, err := w.f.WriteAt(b, w.size); err != nil {
		if terr := w.f.Truncate(w.size); terr != nil {
			w.err = fmt.Errorf("wal: unusable after a failed append (%w), cutting it off failed: %v", err, terr)
			return w.err
		}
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
	if err := syncFile(w.f); err != nil {
		return fmt.Errorf("wal: sync: %w", err)
	}
	return nil
}

// syncFile syncs a log file through fsutil.Full, which tests swap.
func syncFile(f file) error {
	if f, ok := f.(*os.File); ok {
		return fsutil.Full(f)
	}
	return f.Sync()
}

// Close closes the file.
func (w *Writer) Close() error { return w.f.Close() }

// Replay calls fn with each intact record of log file path, in order, and
// returns the length of the intact prefix. A torn last record (incomplete,
// or failing a checksum with nothing but zeros after it) ends the log; a
// damaged record followed by more data is ErrCorrupt.
func Replay(path string, fn func(payload []byte) error) (validBytes int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("wal: open for replay: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("wal: stat for replay: %w", err)
	}
	r := bufio.NewReaderSize(f, 1<<16)
	var hdr [recordHeader]byte
	var payload []byte
	for {
		remaining := info.Size() - validBytes
		if remaining < recordHeader {
			return validBytes, nil
		}
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return validBytes, fmt.Errorf("wal: read %s: %w", path, err)
		}
		if crc32.Checksum(hdr[:4], castagnoli) != binary.LittleEndian.Uint32(hdr[4:]) {
			return validBytes, damaged(r, path, validBytes)
		}
		n := int64(binary.LittleEndian.Uint32(hdr[:]))
		if n == 0 || n > MaxRecord {
			return validBytes, damaged(r, path, validBytes)
		}
		if n > remaining-recordHeader {
			return validBytes, nil
		}
		if int64(cap(payload)) < n {
			payload = make([]byte, n)
		}
		payload = payload[:n]
		if _, err := io.ReadFull(r, payload); err != nil {
			return validBytes, fmt.Errorf("wal: read %s: %w", path, err)
		}
		if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(hdr[8:]) {
			return validBytes, damaged(r, path, validBytes)
		}
		if err := fn(payload); err != nil {
			return validBytes, err
		}
		validBytes += recordHeader + n
	}
}

// damaged decides what a bad record at offset means. Only zeros after it
// (a crash after the file grew but before its data reached the disk) make
// it a torn tail; anything else would be acknowledged records lost.
func damaged(r io.Reader, path string, offset int64) error {
	var buf [4096]byte
	for {
		n, err := r.Read(buf[:])
		for _, b := range buf[:n] {
			if b != 0 {
				return fmt.Errorf("%w: wal %s has a damaged record at byte %d followed by more data", format.ErrCorrupt, path, offset)
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("wal: read %s: %w", path, err)
		}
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
