//go:build ignore

package main

import "math/bits"

// The mover always advances toward the high byte. Reversing the ranks on
// a change of turn keeps forward moves identical for both colors.
type tacticalBoard struct {
	us, them, kings uint64
}

const (
	tacLeft   uint64 = 0x0101010101010101
	tacRight  uint64 = tacLeft << 7
	tacLast   uint64 = 0xff << 56
	tacCenter uint64 = 0x00003c3c3c3c0000
	tacWin           = 32000
)

func tacticalPosition(p position) tacticalBoard {
	var q tacticalBoard
	for row := 0; row < 8; row++ {
		for i := 8*row + 1 - row%2; i < 8*row+8; i += 2 {
			v := p.b[i] * p.side
			if v == 0 {
				continue
			}
			sq := uint64(1) << i
			if v > 0 {
				q.us |= sq
			} else {
				q.them |= sq
			}
			if v == 2 || v == -2 {
				q.kings |= sq
			}
		}
	}
	if p.side < 0 {
		q.us = bits.ReverseBytes64(q.us)
		q.them = bits.ReverseBytes64(q.them)
		q.kings = bits.ReverseBytes64(q.kings)
	}
	return q
}
func (q tacticalBoard) flip() tacticalBoard {
	return tacticalBoard{bits.ReverseBytes64(q.them), bits.ReverseBytes64(q.us), bits.ReverseBytes64(q.kings)}
}

type tacticalMoves [4]uint64

func (d tacticalMoves) empty() bool { return d[0]|d[1]|d[2]|d[3] == 0 }
func (d tacticalMoves) count() int {
	return bits.OnesCount64(d[0]) + bits.OnesCount64(d[1]) + bits.OnesCount64(d[2]) + bits.OnesCount64(d[3])
}
func (q tacticalBoard) steps() tacticalMoves {
	free := ^(q.us | q.them)
	k := q.us & q.kings
	return tacticalMoves{(q.us &^ tacLeft) << 7 & free, (q.us &^ tacRight) << 9 & free,
		(k &^ tacRight) >> 7 & free, (k &^ tacLeft) >> 9 & free}
}
func (q tacticalBoard) jumps(src uint64) tacticalMoves {
	free := ^(q.us | q.them)
	k := src & q.kings
	return tacticalMoves{
		((src &^ tacLeft) << 7 & q.them &^ tacLeft) << 7 & free,
		((src &^ tacRight) << 9 & q.them &^ tacRight) << 9 & free,
		((k &^ tacRight) >> 7 & q.them &^ tacRight) >> 7 & free,
		((k &^ tacLeft) >> 9 & q.them &^ tacLeft) >> 9 & free,
	}
}

func (q tacticalBoard) play(from, to, captured uint64) tacticalBoard {
	q.us = q.us&^from | to
	q.them &^= captured
	king := q.kings&from != 0 || to&tacLast != 0
	q.kings &^= from | captured
	if king {
		q.kings |= to
	}
	return q
}

// Positional terms are in thousandths of a man. Preserve the home guard,
// favor potential crowns, and keep kings active away from the edges.
func (q tacticalBoard) shape() int {
	k := q.us & q.kings
	m := q.us &^ k
	return 60*bits.OnesCount64(m&0xff) +
		18*bits.OnesCount64(m&0x00000000ffff0000) +
		62*bits.OnesCount64(m&0x0000ffff00000000) +
		185*bits.OnesCount64(m&0x00ff000000000000) +
		31*bits.OnesCount64(q.us&tacCenter) +
		45*bits.OnesCount64(k&tacCenter) -
		46*bits.OnesCount64(k&(tacLeft|tacRight|tacLast|0xff))
}

// Minimum king approach distance ignoring blockers. Used only when closing
// out a material lead on a sparse board.
func tacRange(front, target uint64) int {
	for d := 1; d <= 7; d++ {
		cols := (front&^tacLeft)>>1 | (front&^tacRight)<<1
		front |= cols<<8 | cols>>8
		if front&target != 0 {
			return d
		}
	}
	return 8
}
func (q tacticalBoard) value(moves tacticalMoves) int {
	r := q.flip()
	a, b := bits.OnesCount64(q.us), bits.OnesCount64(q.them)
	ka, kb := q.us&q.kings, q.them&q.kings
	mat := 1000*(a-b) + 765*(bits.OnesCount64(ka)-bits.OnesCount64(kb))
	v := mat + q.shape() - r.shape() + 17*(moves.count()-r.steps().count())
	if mat != 0 {
		// Equal exchanges are better for the side with the advantage.
		if mat > 0 {
			v += 32 * (12 - b)
		} else {
			v -= 32 * (12 - a)
		}
		if a+b <= 8 {
			if mat >= 700 && ka != 0 {
				v -= 46 * tacRange(ka, q.them)
			}
			if mat <= -700 && kb != 0 {
				v += 46 * tacRange(kb, q.us)
			}
		}
	}
	return v
}

// A forced jump consumes no quiet-search budget. Continue on the same
// side with just the landing piece until a whole legal turn has completed.
func (q tacticalBoard) capture(dst tacticalMoves, quiet, ply, alpha, beta int) int {
	best := -tacWin
	for dir, mask := range dst {
		step := [4]int{-7, -9, 7, 9}[dir]
		for mask != 0 {
			to := mask & -mask
			mask &= mask - 1
			mid := bits.RotateLeft64(to, step)
			from := bits.RotateLeft64(mid, step)
			r := q.play(from, to, mid)
			var cont tacticalMoves
			if to&tacLast == 0 || q.kings&from != 0 {
				cont = r.jumps(to)
			}
			var score int
			if cont.empty() {
				score = -r.flip().search(quiet, ply+1, -beta, -alpha)
			} else {
				score = r.capture(cont, quiet, ply, alpha, beta)
			}
			best = max(best, score)
			if best >= beta {
				return best
			}
			alpha = max(alpha, best)
		}
	}
	return best
}
func (q tacticalBoard) search(quiet, ply, alpha, beta int) int {
	if q.us == 0 {
		return ply - tacWin
	}
	if jumps := q.jumps(q.us); !jumps.empty() {
		return q.capture(jumps, quiet, ply, alpha, beta)
	}
	dst := q.steps()
	if dst.empty() {
		return ply - tacWin
	}
	if quiet <= 0 {
		return q.value(dst)
	}
	best := -tacWin
	for dir, mask := range dst {
		step := [4]int{-7, -9, 7, 9}[dir]
		for mask != 0 {
			to := mask & -mask
			mask &= mask - 1
			from := bits.RotateLeft64(to, step)
			r := q.play(from, to, 0)
			score := -r.flip().search(quiet-1, ply+1, -beta, -alpha)
			best = max(best, score)
			if best >= beta {
				return best
			}
			alpha = max(alpha, best)
		}
	}
	return best
}

// Evaluate every legal turn separately. Full root windows keep the scores
// exact even when a learner selects a move other than the highest scorer.
// Depth 1 resolves forced jumps only, depth 2 adds a quiet reply, etc.
func evaluateTurns(p position, choices []move, depth int, out []float64) {
	q := tacticalPosition(p)
	mirror := 0
	if p.side < 0 {
		mirror = 56
	}
	for i, m := range choices {
		from := uint64(1) << (int(m.path[0]) ^ mirror)
		to := uint64(1) << (int(m.path[max(1, m.jumps)]) ^ mirror)
		var captured uint64
		for j := 0; j < m.jumps; j++ {
			mid := (int(m.path[j]) + int(m.path[j+1])) / 2
			captured |= uint64(1) << (mid ^ mirror)
		}
		r := q.play(from, to, captured)
		out[i] = float64(-r.flip().search(depth-1, 1, -tacWin, tacWin)) / 1000
	}
}
