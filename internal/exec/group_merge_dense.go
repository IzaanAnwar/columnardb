package exec

// mergeDense combines the workers' groups under a global key layout,
// where a packed key means the same to every worker. Partitions are
// ranges of packed keys, so no hashing is needed.
func mergeDense(workers []*groupWorker, bits uint) []*groupPartition {
	parts := 1
	if totalGroups(workers) >= serialMergeBelow {
		parts = len(workers)
	}
	if workers[0].direct {
		return mergeDirect(workers, parts, bits)
	}
	partOf := func(pk uint32) int { return int(uint64(pk) * uint64(parts) >> bits) }
	buckets := make([]workerBuckets, len(workers))
	forEach(len(workers), parts > 1, func(i int) {
		w := workers[i]
		buckets[i] = w.buf.bucket(w.entries(false), parts, func(e *groupEntry) int { return partOf(w.packedKeys[e.g]) })
	})
	out := make([]*groupPartition, parts)
	forEach(parts, parts > 1, func(p int) {
		// Partition p holds the packed keys pk with pk*parts>>bits == p.
		size := uint64(1) << bits
		lo := (uint64(p)*size + uint64(parts) - 1) / uint64(parts)
		hi := (uint64(p+1)*size + uint64(parts) - 1) / uint64(parts)
		ids := make([]uint32, hi-lo)
		n := 0
		for i := range buckets {
			n += len(buckets[i].part(p))
		}
		gp := workers[p].buf.part.partition(workers[0].states, n)
		// Worker groups are read in id order, the order of their state:
		// looked up by packed key instead, each would be a cache miss.
		for wi, w := range workers {
			for _, e := range buckets[wi].part(p) {
				id := &ids[uint64(w.packedKeys[e.g])-lo]
				if *id == 0 {
					gp.refs = append(gp.refs, groupRef{uint32(wi), e.k})
					gp.states.appendFrom(w.states, e.g)
					*id = uint32(len(gp.refs))
					continue
				}
				gp.states.merge(*id-1, w.states, e.g)
			}
		}
		out[p] = gp
	})
	return out
}

// mergeDirect merges workers whose group ids are packed keys, walking the
// key space in order.
func mergeDirect(workers []*groupWorker, parts int, bits uint) []*groupPartition {
	size := 1 << bits
	out := make([]*groupPartition, parts)
	forEach(parts, parts > 1, func(p int) {
		gp := workers[p].buf.part.partition(workers[0].states, 0)
		for pk := size * p / parts; pk < size*(p+1)/parts; pk++ {
			id := -1
			for wi, w := range workers {
				if w.present == nil || !w.present.Get(pk) {
					continue
				}
				if id < 0 {
					id = len(gp.refs)
					gp.refs = append(gp.refs, groupRef{uint32(wi), uint32(pk)})
					gp.states.appendFrom(w.states, uint32(pk))
					continue
				}
				gp.states.merge(uint32(id), w.states, uint32(pk))
			}
		}
		out[p] = gp
	})
	return out
}
