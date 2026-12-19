package exec

import "github.com/IzaanAnwar/columnardb/internal/kernel"

// groupOrder lists a batch's rows by group, for a worker with at most
// smallGroups groups, so that a float sum adds each group's values as one
// run, kept in registers by kernel.SumFloatSelected. Added row by row into
// the state slab instead, each compensated add waits on the store of an
// earlier one to an address the CPU cannot predict: about 9 ns a row,
// most of TPC-H Q1.
type groupOrder struct {
	// isBuilt marks pos as the order of the batch's gids, which every
	// slot without nulls shares.
	isBuilt bool
	pos     []int32 // batch positions, group 0's first
	// start[g] is where group g's positions begin; start[groups] is the end.
	start [smallGroups + 1]int32
	vals  []float64
}

// build orders gids, all below groups, by group. The counts and cursors
// are kept per lane for the reason smallTables is.
func (o *groupOrder) build(gids []uint32, groups int) {
	var n [smallLanes][smallGroups]int32
	i := 0
	for ; i+smallLanes <= len(gids); i += smallLanes {
		g := gids[i : i+smallLanes : i+smallLanes]
		n[0][g[0]]++
		n[1][g[1]]++
		n[2][g[2]]++
		n[3][g[3]]++
	}
	for ; i < len(gids); i++ {
		n[0][gids[i]]++
	}
	var at int32
	for g := range groups {
		o.start[g] = at
		for l := range smallLanes {
			n[l][g], at = at, at+n[l][g]
		}
	}
	o.start[groups] = at
	o.pos = resize(o.pos, len(gids))
	pos := o.pos
	i = 0
	for ; i+smallLanes <= len(gids); i += smallLanes {
		g := gids[i : i+smallLanes : i+smallLanes]
		pos[n[0][g[0]]] = int32(i)
		n[0][g[0]]++
		pos[n[1][g[1]]] = int32(i + 1)
		n[1][g[1]]++
		pos[n[2][g[2]]] = int32(i + 2)
		n[2][g[2]]++
		pos[n[3][g[3]]] = int32(i + 3)
		n[3][g[3]]++
	}
	for ; i < len(gids); i++ {
		pos[n[0][gids[i]]] = int32(i)
		n[0][gids[i]]++
	}
}

// addFloatSums adds vals, in the batch order o was built from, to the
// float sums of slot sl, one run per group.
func (s *groupStates) addFloatSums(sl *stateSlot, o *groupOrder, groups int, vals []float64) {
	o.vals = resize(o.vals, len(o.pos))
	for k, p := range o.pos {
		o.vals[k] = vals[p]
	}
	for g := range groups {
		from, to := o.start[g], o.start[g+1]
		if from == to {
			continue
		}
		run, _ := kernel.SumFloatSelected(o.vals[from:to], nil)
		st := s.slab[g*s.stride+sl.off:][:4]
		sum := loadFloat2(st[1:])
		sum.Merge(run)
		st[0] += uint64(to - from)
		storeFloat2(st[1:], sum)
	}
}

// addFloats folds vals into the groups gids of slot sl.
func (w *groupWorker) addFloats(sl *stateSlot, gids []uint32, vals []float64) {
	if sl.kind != stateFloatSum || w.groups > smallGroups || len(gids) == 0 {
		w.states.addFloats(sl, gids, vals)
		return
	}
	o, batch := &w.buf.byGroup, w.buf.gids
	isBatch := len(gids) == len(batch) && &gids[0] == &batch[0]
	if !isBatch || !o.isBuilt {
		o.build(gids, w.groups)
		o.isBuilt = isBatch
	}
	w.states.addFloatSums(sl, o, w.groups, vals)
}
