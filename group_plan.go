package columnardb

import (
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// packedBudget bounds what one query spends, over all its workers, on
// arrays indexed by packed key or dictionary code. Past it, keys are
// hashed: the tables then grow with the groups met, not the key space.
const packedBudget = 64 << 20

// packedLimits is one worker's share of packedBudget. A worker holds the
// arrays of a global layout or those of per-segment layouts, never both,
// so each path may spend the whole share.
type packedLimits struct{ perWorker int }

func newPackedLimits(workers int) packedLimits {
	return packedLimits{perWorker: packedBudget / max(1, workers)}
}

// globalBits is the widest global layout whose packed key to group id
// array fits.
func (l packedLimits) globalBits() uint { return widestFitting(l.perWorker, 4) }

// direct reports whether a layout of b bits may index aggregate state
// directly: a state row and a present bit for every key.
func (l packedLimits) direct(b uint, bytesPerGroup int) bool {
	return bytesPerGroup<<b+(1<<b)/8 <= l.perWorker
}

// segmentBits is the widest per-segment layout. Its array takes at most
// half the share; dictionary code arrays get the rest.
func (l packedLimits) segmentBits() uint {
	return min(denseKeyBits, widestFitting(l.perWorker/2, 4))
}

// maxCodes is the largest dictionary whose code array is kept, when each
// of dictKeys key columns may keep one.
func (l packedLimits) maxCodes(dictKeys int) int {
	left := l.perWorker - 4<<l.segmentBits()
	return min(1<<denseKeyBits, left/4/max(1, dictKeys))
}

// widestFitting returns the most bits b with bytesPerKey<<b <= budget.
func widestFitting(budget, bytesPerKey int) uint {
	n := budget / bytesPerKey
	if n == 0 {
		return 0
	}
	return uint(bits.Len(uint(n))) - 1
}

func scannedSegments(sc *scan) (segs []*format.Segment, rows uint64) {
	for _, t := range sc.tasks {
		if seg := t.part.seg; len(segs) == 0 || segs[len(segs)-1] != seg {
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
	workers     int
	global      *keyLayout
	direct      bool
	segmentBits uint
	maxCodes    int
}

func planGroupBy(sc *scan, keys []schema.Column, bytesPerGroup int) groupPlan {
	segs, rows := scannedSegments(sc)
	p := groupPlan{workers: max(1, min(sc.parallelism, len(sc.tasks)))}
	l := newPackedLimits(p.workers)
	p.global = newGlobalLayout(segs, keys, min(globalKeyBits(rows), l.globalBits()))
	p.direct = p.global != nil && l.direct(p.global.totalBits, bytesPerGroup)
	p.segmentBits = l.segmentBits()
	dictKeys := 0
	for _, k := range keys {
		if k.Type == schema.TypeString {
			dictKeys++
		}
	}
	p.maxCodes = l.maxCodes(dictKeys)
	return p
}
