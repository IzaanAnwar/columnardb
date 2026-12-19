package format

import "unsafe"

// Unsigned is the set of FOR code widths.
type Unsigned interface {
	~uint8 | ~uint16 | ~uint32 | ~uint64
}

// View reinterprets little-endian bytes as a slice of T without copying.
// Regions are 8-byte aligned within the file and the file is page aligned
// in memory, so the cast is always aligned. Zero-copy matters here: a scan
// that first decoded into []int64 would spend more time copying than
// comparing.
func View[T Unsigned | ~int64 | ~float64](b []byte) []T {
	if len(b) == 0 {
		return nil
	}
	var zero T
	return unsafe.Slice((*T)(unsafe.Pointer(&b[0])), len(b)/int(unsafe.Sizeof(zero)))
}

// Words views bytes as bitset words.
func Words(b []byte) []uint64 { return View[uint64](b) }

func hostIsLittleEndian() bool {
	x := uint16(1)
	return *(*byte)(unsafe.Pointer(&x)) == 1
}
