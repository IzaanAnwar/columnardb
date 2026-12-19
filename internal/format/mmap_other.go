//go:build !unix

package format

import (
	"io"
	"os"
	"unsafe"
)

// Without mmap the file is read into an 8-byte aligned buffer instead.
func mapFile(f *os.File, size int64) ([]byte, func() error, error) {
	words := make([]uint64, (size+7)/8)
	if size == 0 {
		return nil, func() error { return nil }, nil
	}
	buf := unsafe.Slice((*byte)(unsafe.Pointer(&words[0])), size)
	if _, err := io.ReadFull(f, buf); err != nil {
		return nil, nil, err
	}
	return buf, func() error { return nil }, nil
}
