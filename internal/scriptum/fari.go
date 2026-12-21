package scriptum

import (
	"slices"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
)

// FariScope binds the dialect and the ordered pair of writers to a draft
// and optionally one proposal. A general pair conversation has no draft.
type FariScope struct {
	Writers  [2]string `json:"writers"`
	Draft    string    `json:"draft"`
	Decision string    `json:"decision"`
}

func (s FariScope) Bundle(swarmID string) string {
	return nex.Hash(struct {
		Dialect, Swarm string
		Scope          FariScope
	}{"nectere/fari/utf8-fd00/v1", swarmID, s})
}

// Citation discloses the signed, salted commitment and its links. The actual
// utterance and salt stay with the two participants. A signature alone says
// nothing about the meaning of the turn or agreement with the resulting edit.
// An empty Protocol identifies a legacy fari/stream/v0 citation.
type Citation struct {
	Protocol string        `json:"protocol,omitempty"`
	Scope    FariScope     `json:"scope"`
	Swarm    string        `json:"swarm"`
	Call     string        `json:"call"`
	Node     decision.Node `json:"node"`
}

func (d *draft) verifyCitation(c *Citation, writer string) error {
	if c.Scope.Decision != "" {
		if _, ok := d.graph.Node(c.Scope.Decision); !ok {
			return ErrMismatch
		}
	}
	if len(d.pending) > 0 {
		if _, ok := d.pending[c.Scope.Decision]; !ok {
			return ErrMismatch
		}
	}
	return verifyFrame(c, writer, d.ledger, func(id string) (nex.Public, bool) {
		j := slices.IndexFunc(d.plan.Writers, func(p nex.Public) bool { return p.ID() == id })
		if j < 0 {
			return nex.Public{}, false
		}
		return d.plan.Writers[j], true
	})
}

func verifyFrame(c *Citation, writer, ledger string, pin func(string) (nex.Public, bool)) error {
	a, b := c.Scope.Writers[0], c.Scope.Writers[1]
	if c.Swarm == "" || c.Call == "" || c.Scope.Draft != ledger || a >= b || (writer != a && writer != b) {
		return ErrMismatch
	}
	proto := c.Protocol
	if proto == "" {
		proto = fari.ProtocolV0
	} else if proto != fari.ProtocolV0 && proto != fari.ProtocolV1 {
		return ErrMismatch
	}
	rec := c.Node.Record
	if rec.Ledger != nex.Hash([]string{proto, c.Call, c.Scope.Bundle(c.Swarm), a, b}) {
		return ErrMismatch
	}
	for i, id := range c.Scope.Writers {
		pub, ok := pin(id)
		if !ok {
			return ErrMismatch
		}
		if rec.Author == id {
			want := nex.Hash([]string{proto, []string{"a", "b"}[i]})
			if rec.Scope != want || c.Node.Verify(pub) != nil {
				return ErrMismatch
			}
		}
	}
	if rec.Author != a && rec.Author != b {
		return ErrMismatch
	}
	return nil
}
