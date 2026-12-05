package main

// charged is the union of whole spool blocks ever made writable and not
// reclaimed. It backs both outstanding read permits and written bytes. It
// intentionally holds a failed writer's partial blocks for its successor.
// The backing bound therefore also holds for the heap/segmented fallback.
type balance struct {
	permit, resident, backed int64
	charged                  map[int64]struct{}
}

func blockStart(pos int64) int64 { return pos / spoolBlock * spoolBlock }

func (b *balance) reserve(from, to, room int64) int64 {
	for at := from; at < to; {
		block := blockStart(at)
		if _, ok := b.charged[block]; !ok {
			if room < spoolBlock {
				return at
			}
			room -= spoolBlock
			b.backed += spoolBlock
			b.charged[block] = struct{}{}
		}
		at += min(to-at, spoolBlock-(at-block))
	}
	return to
}

func (b *balance) reclaim(from, to int64) int64 {
	var freed int64
	for off := from; off < to; off += spoolBlock {
		if _, ok := b.charged[off]; ok {
			delete(b.charged, off)
			freed += spoolBlock
		}
	}
	b.backed -= freed
	return freed
}
