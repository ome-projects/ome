package gangplacement

import (
	"fmt"
	"slices"
)

type pool struct {
	domains, size, narrow, wide, spare int8
}

type batchSize struct{ narrow, wide int }

var widths = [][2]int8{{1, 1}, {1, 2}, {1, 4}, {2, 2}, {2, 4}, {2, 8}, {4, 4}, {4, 8}, {8, 8}}

func (p pool) spares(visit func(room)) {
	for a := int8(0); a <= min(p.spare, p.size); a++ {
		for b := int8(0); b <= min(p.spare-a, p.size); b++ {
			c := p.spare - a - b
			if c <= p.size && (p.domains == 3 || c == 0) {
				visit(room{a, b, c})
			}
		}
	}
}

// Each side must exist in the service, even if this batch moves none of it.
// Non-rolling gangs occupy the remaining nodes for the entire search.
func (p pool) canFill(left room, counts batchSize, d int8) bool {
	if d == p.domains {
		return counts.narrow > 0 && counts.wide > 0
	}
	for wide := int8(0); wide*p.wide <= left[d]; wide++ {
		rest := left[d] - wide*p.wide
		if rest%p.narrow != 0 {
			continue
		}
		next := batchSize{counts.narrow + int(rest/p.narrow), counts.wide + int(wide)}
		if p.canFill(left, next, d+1) {
			return true
		}
	}
	return false
}

func (p pool) layouts(counts batchSize, visit func(roll)) {
	batch := make([]gang, 0, counts.narrow+counts.wide)
	for i := range counts.narrow {
		batch = append(batch, gang{name: fmt.Sprintf("N%d", i+1), width: p.narrow})
	}
	for i := range counts.wide {
		batch = append(batch, gang{name: fmt.Sprintf("W%d", i+1), width: p.wide})
	}
	p.placeBatch(batch, counts.narrow, func(left room) bool { return p.canFill(left, counts, 0) }, visit)
}

func (p pool) placeBatch(batch []gang, split int, fits func(room) bool, visit func(roll)) {
	p.spares(func(spare room) {
		left := room{}
		for d := range p.domains {
			left[d] = p.size - spare[d]
		}
		p.assignOld(batch, split, 0, left, func(left room) {
			if fits(left) {
				visit(roll{domains: p.domains, spare: spare, batches: [][]gang{slices.Clone(batch)}})
			}
		})
	})
}

// Gangs on the same side can be named in order of their original domain.
// A, B and C keep their names because best fit uses that order to break ties.
func (p pool) assignOld(batch []gang, split, i int, left room, visit func(room)) {
	if i == len(batch) {
		visit(left)
		return
	}
	first := int8(0)
	if i > 0 && i != split && batch[i-1].width == batch[i].width {
		first = batch[i-1].old
	}
	for d := first; d < p.domains; d++ {
		w := batch[i].width
		if left[d] < w {
			continue
		}
		next := left
		next[d] -= w
		batch[i].old = d
		p.assignOld(batch, split, i+1, next, visit)
	}
}

// Rank the proposed batch by the gap between the shares started on each side.
// Within tolerance, the larger batch goes first. Outside it, the smaller gap goes first.
func batchRank(total, started, next batchSize, tolerance int) [4]int {
	skew := 100 * ((started.narrow+next.narrow)*total.wide - (started.wide+next.wide)*total.narrow)
	skew = max(skew, -skew)
	size := next.narrow + next.wide
	if skew <= tolerance*total.narrow*total.wide {
		return [4]int{0, -size, skew, -next.wide}
	}
	return [4]int{1, skew, -size, -next.wide}
}

func ratioBatches(total, step batchSize, tolerance int) []batchSize {
	if min(total.narrow, total.wide, step.narrow, step.wide) <= 0 {
		return nil
	}
	var batches []batchSize
	for done := (batchSize{}); done != total; {
		var best batchSize
		rank := [4]int{2}
		for n := 0; n <= min(step.narrow, total.narrow-done.narrow); n++ {
			for w := 0; w <= min(step.wide, total.wide-done.wide); w++ {
				next := batchSize{n, w}
				score := batchRank(total, done, next, tolerance)
				if n+w > 0 && slices.Compare(score[:], rank[:]) < 0 {
					best, rank = next, score
				}
			}
		}
		batches = append(batches, best)
		done.narrow += best.narrow
		done.wide += best.wide
	}
	return batches
}

func exampleRoll() roll {
	narrow := []int8{1, 1, 1, 1, 1, 1, 1, 0, 2, 2, 2, 2, 2, 2, 2, 2, 2}
	wide := []int8{0, 0, 0, 0, 1}
	r := roll{domains: 3, policy: policies[0]}
	n, w := 0, 0
	for _, step := range ratioBatches(batchSize{len(narrow), len(wide)}, batchSize{4, 1}, 3) {
		var batch []gang
		for range step.narrow {
			batch = append(batch, gang{fmt.Sprintf("N%d", n+1), 2, narrow[n]})
			n++
		}
		for range step.wide {
			batch = append(batch, gang{fmt.Sprintf("W%d", w+1), 4, wide[w]})
			w++
		}
		r.batches = append(r.batches, batch)
	}
	return r
}
