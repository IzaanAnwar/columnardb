package format

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/fsutil"
)

// A deletion vector marks deleted rows of one segment. Deleting never
// rewrites a segment: a new vector file is written and the manifest is
// switched to it, and compaction drops the rows later.
//
// Layout: "CLMNDEL" 0x01 | rows uint64 | words | crc32c of everything before.
var deletesMagic = [8]byte{'C', 'L', 'M', 'N', 'D', 'E', 'L', 1}

// WriteDeletes writes a deletion vector for a segment of rows rows, ahead
// of any later write; the manifest commit that names it makes it durable.
func WriteDeletes(path string, deleted bitset.Bits, rows uint64) error {
	buf := make([]byte, 0, 16+len(deleted)*8+4)
	buf = append(buf, deletesMagic[:]...)
	buf = binary.LittleEndian.AppendUint64(buf, rows)
	for _, w := range deleted {
		buf = binary.LittleEndian.AppendUint64(buf, w)
	}
	buf = binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, castagnoli))
	return fsutil.WriteFileOrdered(path, buf)
}

// ReadDeletes reads a deletion vector for a segment of rows rows.
func ReadDeletes(path string, rows uint64) (bitset.Bits, error) {
	data, err := readShared(path)
	if err != nil {
		return nil, fmt.Errorf("read deletion vector: %w", err)
	}
	words := bitset.Words(int(rows))
	if len(data) != 16+words*8+4 || !bytes.Equal(data[:8], deletesMagic[:]) {
		return nil, fmt.Errorf("%w: deletion vector %s has the wrong size or header", ErrCorrupt, path)
	}
	body := data[:len(data)-4]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(data[len(data)-4:]) {
		return nil, fmt.Errorf("%w: deletion vector %s checksum mismatch", ErrCorrupt, path)
	}
	if binary.LittleEndian.Uint64(data[8:]) != rows {
		return nil, fmt.Errorf("%w: deletion vector %s is for another segment", ErrCorrupt, path)
	}
	out := make(bitset.Bits, words)
	for i := range out {
		out[i] = binary.LittleEndian.Uint64(data[16+i*8:])
	}
	return out, nil
}

func readShared(path string) ([]byte, error) {
	f, err := fsutil.OpenShared(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}
