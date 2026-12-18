package columnardb

// mergeDense combines the workers' groups under a global key layout,
// where a packed key means the same to every worker. Partitions are
// ranges of packed keys, so no hashing is needed.
func mergeDense(workers []*groupWorker, parallelism int, bits uint) []*groupPartition {
	parts := 1
	if totalGroups(workers) >= serialMergeBelow {
		parts = max(1, parallelism)
	}
	if workers[0].direct {
		return mergeDirect(workers, parts, bits)
	}
	partOf := func(pk uint32) int { return int(uint64(pk) * uint64(parts) >> bits) }
	buckets := make([]workerBuckets, len(workers))
	forEach(len(workers), parts > 1, func(i int) {
		w := workers[i]
		buckets[i] = bucketGroups(w.groups, parts, func(g int) int { return partOf(w.packedKeys[g]) })
	})
	out := make([]*groupPartition, parts)
	forEach(parts, parts > 1, func(p int) {
		// Partition p holds the packed keys pk with pk*parts>>bits == p.
		size := uint64(1) << bits
		lo := (uint64(p)*size + uint64(parts) - 1) / uint64(parts)
		hi := (uint64(p+1)*size + uint64(parts) - 1) / uint64(parts)
		ids := make([]uint32, hi-lo)
		gp := newGroupPartition(workers[0].states)
		// Worker groups are read in id order, the order of their state:
		// looked up by packed key instead, each would be a cache miss.
		for wi, w := range workers {
			b := &buckets[wi]
			for _, g := range b.order[b.starts[p]:b.starts[p+1]] {
				id := &ids[uint64(w.packedKeys[g])-lo]
				if *id == 0 {
					*id = gp.add(groupRef{uint32(wi), g}) + 1
				}
				gp.mergeFrom(*id-1, w, g)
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
		gp := newGroupPartition(workers[0].states)
		for pk := size * p / parts; pk < size*(p+1)/parts; pk++ {
			id := -1
			for wi, w := range workers {
				if w.present == nil || !w.present.Get(pk) {
					continue
				}
				if id < 0 {
					id = int(gp.add(groupRef{uint32(wi), uint32(pk)}))
				}
				gp.mergeFrom(uint32(id), w, uint32(pk))
			}
		}
		out[p] = gp
	})
	return out
}
