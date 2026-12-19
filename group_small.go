package columnardb

import "github.com/IzaanAnwar/columnardb/internal/kernel"

// smallGroups bounds the workers whose batches are folded through
// smallTables before reaching the state slab.
const smallGroups = 64

// smallLanes is how many copies of each table a batch spreads its rows
// over: with few groups, consecutive rows mostly hit the same counter,
// and each update would otherwise wait for the store of the one before.
const smallLanes = 4

// smallTables holds a batch's per-group counts and offset sums. A batch
// of at most groupBatchRows offsets of at most 32 bits cannot overflow a
// uint64 sum.
type smallTables struct {
	n   [smallLanes][smallGroups]uint64
	sum [smallLanes][smallGroups]uint64
}

// count adds one to the count of each row's group.
func (t *smallTables) count(gids []uint32) {
	n := &t.n
	i := 0
	for ; i+smallLanes <= len(gids); i += smallLanes {
		g := gids[i : i+smallLanes : i+smallLanes]
		n[0][g[0]%smallGroups]++
		n[1][g[1]%smallGroups]++
		n[2][g[2]%smallGroups]++
		n[3][g[3]%smallGroups]++
	}
	for ; i < len(gids); i++ {
		n[0][gids[i]%smallGroups]++
	}
}

// add counts each row and adds its offset to its group's sum.
func (t *smallTables) add(gids []uint32, offs []uint64) {
	n, sum := &t.n, &t.sum
	offs = offs[:len(gids)]
	i := 0
	for ; i+smallLanes <= len(gids); i += smallLanes {
		g := gids[i : i+smallLanes : i+smallLanes]
		o := offs[i : i+smallLanes : i+smallLanes]
		n[0][g[0]%smallGroups]++
		n[1][g[1]%smallGroups]++
		n[2][g[2]%smallGroups]++
		n[3][g[3]%smallGroups]++
		sum[0][g[0]%smallGroups] += o[0]
		sum[1][g[1]%smallGroups] += o[1]
		sum[2][g[2]%smallGroups] += o[2]
		sum[3][g[3]%smallGroups] += o[3]
	}
	for ; i < len(gids); i++ {
		n[0][gids[i]%smallGroups]++
		sum[0][gids[i]%smallGroups] += offs[i]
	}
}

// take returns and clears group g's count and offset sum.
func (t *smallTables) take(g int) (n, sum uint64) {
	for l := range smallLanes {
		n += t.n[l][g]
		sum += t.sum[l][g]
		t.n[l][g], t.sum[l][g] = 0, 0
	}
	return n, sum
}

// foldCounts adds the batch's counts to the count words of slot sl.
func (s *groupStates) foldCounts(sl *stateSlot, t *smallTables, groups int) {
	for g := range groups {
		if n, _ := t.take(g); n != 0 {
			s.slab[g*s.stride+sl.off] += n
		}
	}
}

// foldIntSums adds the batch's counts and sums, of values base plus the
// offsets, to the integer sums of slot sl.
func (s *groupStates) foldIntSums(sl *stateSlot, t *smallTables, groups int, base int64) {
	for g := range groups {
		n, off := t.take(g)
		if n == 0 {
			continue
		}
		st := s.slab[g*s.stride+sl.off:][:3]
		sum := kernel.Int128{Lo: st[1], Hi: int64(st[2])}
		sum.AddMul(base, n)
		sum.AddUnsigned(off)
		st[0] += n
		st[1], st[2] = sum.Lo, uint64(sum.Hi)
	}
}
