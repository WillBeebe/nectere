package memread

import (
	"errors"
	"unicode/utf8"
)

// Each message occupies one signed logical turn. Counts and byte lengths are
// unsigned big-endian pairs of 16-bit tokens. Two UTF-8 bytes share a token.
const (
	manifest uint16 = 1
	question uint16 = 2
	evidence uint16 = 3
	finish   uint16 = 4
	finished uint16 = 5
)

var errMessage = errors.New("memread: invalid Fari message")

type tokens []uint16

func (t *tokens) count(n int) { *t = append(*t, uint16(n>>16), uint16(n)) }

func (t *tokens) text(s string) {
	t.count(len(s))
	for i := 0; i < len(s); i += 2 {
		w := uint16(s[i]) << 8
		if i+1 < len(s) {
			w |= uint16(s[i+1])
		}
		*t = append(*t, w)
	}
}

func (t *tokens) ids(ids []string) {
	t.count(len(ids))
	for _, id := range ids {
		t.text(id)
	}
}

func encodeGrant(g Grant) tokens {
	v := g.Version
	t := tokens{manifest, uint16(v >> 48), uint16(v >> 32), uint16(v >> 16), uint16(v)}
	t.text(g.Scope)
	t.count(len(g.Rooms))
	for _, room := range g.Rooms {
		t.text(room.Name)
		t.ids(room.IDs)
	}
	return t
}

func encodeRequest(req Request) tokens {
	t := tokens{question, uint16(req.Limit)}
	t.text(req.Question)
	t.ids(req.IDs)
	return t
}

func encodeHits(hits []Hit) tokens {
	t := tokens{evidence}
	t.count(len(hits))
	for _, hit := range hits {
		t.text(hit.ID)
		t.text(hit.Text)
	}
	return t
}

// Once malformed, the remainder of a turn cannot restore a valid cursor.
type cursor struct {
	left []uint16
	bad  bool
}

func (c *cursor) word() uint16 {
	if c.bad || len(c.left) == 0 {
		c.bad = true
		return 0
	}
	w := c.left[0]
	c.left = c.left[1:]
	return w
}

func (c *cursor) count(max int) int {
	n := uint32(c.word())<<16 | uint32(c.word())
	if c.bad || n > uint32(max) {
		c.bad = true
		return 0
	}
	return int(n)
}

func (c *cursor) text(max int) string {
	n := c.count(max)
	if n == 0 || (n+1)/2 > len(c.left) {
		c.bad = true
		return ""
	}
	b := make([]byte, n)
	for i := 0; i < n; i += 2 {
		w := c.word()
		b[i] = byte(w >> 8)
		if i+1 < n {
			b[i+1] = byte(w)
		} else if byte(w) != 0 {
			c.bad = true
		}
	}
	if !utf8.Valid(b) {
		c.bad = true
	}
	return string(b)
}

func (c *cursor) ids(max int) []string {
	n := c.count(max)
	if n == 0 || n > len(c.left)/3 {
		c.bad = true
		return nil
	}
	ids := make([]string, n)
	for i := range ids {
		ids[i] = c.text(128)
	}
	return ids
}

func (c *cursor) done() bool { return !c.bad && len(c.left) == 0 }

func decodeGrant(words []uint16) (Grant, error) {
	c := cursor{left: words}
	if c.word() != manifest {
		return Grant{}, errMessage
	}
	var g Grant
	for range 4 {
		g.Version = g.Version<<16 | uint64(c.word())
	}
	g.Scope = c.text(255)
	g.Rooms = make([]Room, c.count(4096))
	remaining := 65536
	for i := range g.Rooms {
		g.Rooms[i] = Room{Name: c.text(63), IDs: c.ids(remaining)}
		remaining -= len(g.Rooms[i].IDs)
	}
	if !c.done() {
		return Grant{}, errMessage
	}
	return g, nil
}

func decodeRequest(words []uint16) (Request, error) {
	c := cursor{left: words}
	if c.word() != question {
		return Request{}, errMessage
	}
	req := Request{Limit: int(c.word()), Question: c.text(16 << 10), IDs: c.ids(65536)}
	if !c.done() || req.Limit < 1 || req.Limit > 16 || !validText(req.Question, 16<<10) {
		return Request{}, errMessage
	}
	return req, nil
}

func decodeHits(words []uint16) ([]Hit, error) {
	c := cursor{left: words}
	if c.word() != evidence {
		return nil, errMessage
	}
	hits := make([]Hit, c.count(16))
	for i := range hits {
		hits[i] = Hit{ID: c.text(128), Text: c.text(64 << 10)}
	}
	if !c.done() {
		return nil, errMessage
	}
	return hits, nil
}
