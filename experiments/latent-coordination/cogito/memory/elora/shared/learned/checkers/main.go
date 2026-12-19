package main

const games, limit = 1000, 500

type board [64]int8 // +1 moves down, -1 moves up. Kings are +2 and -2.
type position struct {
	b    board
	side int8
}
type move struct {
	next  position
	path  [13]byte // origin and up to twelve landing squares
	jumps int
	crown bool
}

func start() position {
	p := position{side: 1}
	for i := 0; i < 24; i++ {
		if (i/8+i%8)%2 == 1 {
			p.b[i] = 1
			p.b[63-i] = -1
		}
	}
	return p
}

// Generate a whole turn. Only complete capture chains are offered.
func expand(p position, from int, m move, jump bool, out *[]move) {
	piece := p.b[from]
	for _, dy := range []int{-1, 1} {
		if piece == p.side && dy != int(p.side) {
			continue
		}
		for _, dx := range []int{-1, 1} {
			step := 1
			if jump {
				step = 2
			}
			y, x := from/8+dy*step, from%8+dx*step
			if y < 0 || x < 0 || y > 7 || x > 7 || p.b[8*y+x] != 0 {
				continue
			}
			to := 8*y + x
			q, n := p, m
			if jump {
				mid := (from + to) / 2
				if p.b[mid]*p.side >= 0 {
					continue
				}
				q.b[mid] = 0
				n.jumps++
			}
			q.b[from], q.b[to] = 0, piece
			n.path[max(1, n.jumps)] = byte(to)
			n.crown = piece == p.side && (y == 0 || y == 7)
			if n.crown {
				q.b[to] *= 2
			}
			if jump && !n.crown {
				before := len(*out)
				expand(q, to, n, true, out)
				if len(*out) > before {
					continue
				}
			}
			q.side = -p.side
			n.next = q
			*out = append(*out, n)
		}
	}
}

func legal(p position) []move {
	var out []move
	for _, jump := range []bool{true, false} {
		for from, v := range p.b {
			if v*p.side > 0 {
				m := move{}
				m.path[0] = byte(from)
				expand(p, from, m, jump, &out)
			}
		}
		if len(out) > 0 {
			break
		} // a capture anywhere forbids every quiet move
	}
	return out
}

type book map[position][]move

func (b book) add(p position, depth int) {
	if _, ok := b[p]; ok || depth == 0 {
		return
	}
	b[p] = legal(p)
	for _, m := range b[p] {
		b.add(m.next, depth-1)
	}
}
