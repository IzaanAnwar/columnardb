package exec

import (
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/format"
)

// PackedBudget bounds what one query spends, over all its workers, on
// arrays indexed by packed key or dictionary code. Past it, keys are
// hashed: the tables then grow with the groups met, not the key space.
// It bounds the workers' arrays; the merge and pooled buffers can add up
// to as much again.
const PackedBudget = 64 << 20

// packedLimits is one worker's share of PackedBudget. A worker holds the
// arrays of a global layout or those of per-segment layouts, never both,
// so each path may spend the whole share.
type packedLimits struct{ perWorker int }

func newPackedLimits(workers int) packedLimits {
	return packedLimits{perWorker: PackedBudget / max(1, workers)}
}

// globalBits is the widest global layout whose packed key to group id
// array fits.
func (l packedLimits) globalBits() (uint, bool) { return widestFitting(l.perWorker, 4) }

// direct reports whether a layout of b bits may index aggregate state
// directly: a state row and a present bit for every key.
func (l packedLimits) direct(b uint, bytesPerGroup int) bool {
	return bytesPerGroup<<b+(1<<b)/8 <= l.perWorker
}

// segmentShare is what a worker may spend on the arrays of a segment:
// what is left of its share, in bytes, and the most entries one array may
// have. The dictionary code arrays are charged first, at the size of their
// dictionaries, and the packed key array gets the rest.
type segmentShare struct {
	bytes   int
	entries int
}

// newSegmentShare starts a worker's share of bytes in a segment of rows
// rows scanned by workers workers. Its arrays are cleared on every segment
// it enters, so their entries are bounded by the rows it can expect to
// scan there, at segmentEntriesPerRow a row; 1<<denseKeyBits entries are
// always allowed, as clearing so few costs little.
func newSegmentShare(bytes int, rows uint64, workers int) segmentShare {
	perWorker := rows * segmentEntriesPerRow / uint64(max(1, workers))
	return segmentShare{bytes: bytes, entries: int(max(1<<denseKeyBits, min(perWorker, 1<<31)))}
}

// segmentEntriesPerRow is how many array entries a worker may clear per
// row it scans: 32 bytes, about a nanosecond, less than finding a row's
// group costs, so that clearing never dominates a scan.
const segmentEntriesPerRow = 8

// takeCodes reports whether a code array for a dictionary of n entries
// fits, and charges it if so.
func (s *segmentShare) takeCodes(n int) bool {
	return n <= s.entries && s.take(4*n)
}

// take reports whether n bytes fit, and charges them if so.
func (s *segmentShare) take(n int) bool {
	if n > s.bytes {
		return false
	}
	s.bytes -= n
	return true
}

// bits returns the widest per-segment layout the rest allows.
func (s segmentShare) bits() (uint, bool) {
	b, ok := widestFitting(s.bytes, 4)
	return min(uint(bits.Len(uint(s.entries)))-1, b), ok
}

// widestFitting returns the most bits b with bytesPerKey<<b <= budget,
// and false when not even one key fits.
func widestFitting(budget, bytesPerKey int) (uint, bool) {
	n := budget / bytesPerKey
	if n <= 0 {
		return 0, false
	}
	return uint(bits.Len(uint(n))) - 1, true
}

func scannedSegments(sc *scan) (segs []*format.Segment, rows uint64) {
	for _, t := range sc.tasks {
		if seg := t.part.Seg; len(segs) == 0 || segs[len(segs)-1] != seg {
			segs = append(segs, seg)
			rows += seg.Footer.Rows
		}
	}
	return segs, rows
}

// globalKeyBits sizes a global layout's arrays to the data: an array
// much larger than the rows scanned would be mostly empty.
func globalKeyBits(rows uint64) uint {
	return min(maxGlobalKeyBits, max(denseKeyBits, uint(bits.Len64(4*rows))))
}

// groupPlan is how a group-by finds group ids, sized to the workers that
// will run: a query over few blocks starts few workers.
type groupPlan struct {
	workers int
	global  *keyLayout
	direct  bool
	share   int
}

func planGroupBy(sc *scan, keys []groupKey, bytesPerGroup int) groupPlan {
	segs, rows := scannedSegments(sc)
	p := groupPlan{workers: max(1, min(sc.parallelism, len(sc.tasks)))}
	l := newPackedLimits(p.workers)
	p.share = l.perWorker
	if b, ok := l.globalBits(); ok {
		p.global = newGlobalLayout(segs, keys, min(globalKeyBits(rows), b))
	}
	p.direct = p.global != nil && l.direct(p.global.totalBits, bytesPerGroup)
	return p
}
