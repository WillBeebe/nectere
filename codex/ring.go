package codex

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// This original domain is part of v1 placement and every signed proof.
	protocol = "nectere/scriptum/ring/v1"
	// Partitions is the fixed number of slots in a ring.
	Partitions = 4096
	// Replicas is the number of owners in distinct failure domains per record.
	Replicas = 3
	// Quorum is the number of distinct owners required in each replication phase.
	Quorum = 2
	// MaxHosts is the maximum number of authorized storage hosts in a ring.
	MaxHosts = 100
	// MaxWriters is the maximum number of records per session.
	MaxWriters = 4096
	// MaxBodyBytes bounds one record, including its application signature.
	MaxBodyBytes = 16 << 10
)

// Host binds one storage identity to its failure domain.
type Host struct {
	Key    nex.Public
	Domain string
}

// Ring is an immutable placement map authenticated by its digest.
type Ring struct {
	digest string
	keys   map[string]nex.Public
	slots  [Partitions][Replicas]string
}

// New pins the roster. A signing key can vote at most once, even when
// presented with multiple encryption keys or domain names.
func New(hosts []Host) (*Ring, error) {
	if len(hosts) < Replicas || len(hosts) > MaxHosts {
		return nil, errors.New("codex: require 3 to 100 hosts")
	}
	r := &Ring{keys: make(map[string]nex.Public, len(hosts))}
	domains := make(map[string]string, len(hosts))
	signers := make(map[string]bool, len(hosts))
	ids := make([]string, 0, len(hosts))
	for _, h := range hosts {
		if h.Key.Validate() != nil || signers[string(h.Key.Signing)] || len(h.Domain) == 0 || len(h.Domain) > 128 || !utf8.ValidString(h.Domain) || strings.TrimSpace(h.Domain) != h.Domain {
			return nil, errors.New("codex: invalid or duplicate host")
		}
		signers[string(h.Key.Signing)] = true
		id := h.Key.ID()
		r.keys[id] = nex.Public{Signing: slices.Clone(h.Key.Signing), Encryption: slices.Clone(h.Key.Encryption)}
		ids = append(ids, id)
		domains[id] = h.Domain
	}

	// Rendezvous on the fixed-width partition index and public key ID.
	// Sorting makes the lower ID win any ties, independent of input order.
	slices.Sort(ids)
	var primary [Partitions]string
	var best [Partitions][sha256.Size]byte
	const prefix = protocol + "/owner/"
	var input [len(prefix) + 2 + 64]byte
	copy(input[:], prefix)
	for _, id := range ids {
		copy(input[len(prefix)+2:], id)
		for slot := range Partitions {
			binary.BigEndian.PutUint16(input[len(prefix):], uint16(slot))
			score := sha256.Sum256(input[:])
			if primary[slot] == "" || bytes.Compare(score[:], best[slot][:]) > 0 {
				primary[slot], best[slot] = id, score
			}
		}
	}
	for slot := range r.slots {
		owners := &r.slots[slot]
		n := 0
		for j := range Partitions {
			id := primary[(slot+j)%Partitions]
			if domains[id] == domains[owners[0]] || domains[id] == domains[owners[1]] {
				continue
			}
			owners[n] = id
			n++
			if n == Replicas {
				break
			}
		}
		if n != Replicas {
			return nil, errors.New("codex: require three independent placement domains")
		}
	}
	r.digest = nex.Hash(struct {
		Protocol string
		Domains  map[string]string
		Slots    [][Replicas]string
	}{protocol, domains, r.slots[:]})
	return r, nil
}

// Digest commits to the protocol, host identities, domains and slot assignments.
func (r *Ring) Digest() string { return r.digest }

// Owners returns the host IDs in preference order, starting with the primary.
func (r *Ring) Owners(session, writer string) [Replicas]string {
	h := sha256.Sum256([]byte(protocol + "/writer/" + session + "/" + writer))
	return r.slots[binary.BigEndian.Uint16(h[:2])>>4]
}

func validID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Record pairs a writer ID with its exact application-defined bytes.
type Record struct {
	Writer string
	Body   []byte
}

func (r Record) valid() bool {
	return validID(r.Writer) && len(r.Body) > 0 && len(r.Body) <= MaxBodyBytes
}

func (r Record) digest() string {
	h := sha256.Sum256(r.Body)
	return hex.EncodeToString(h[:])
}

// Receipt is one owner's signature over a record digest and its placement context.
type Receipt struct {
	Owner     string
	Signature []byte
}

// Certificate binds the SHA-256 digest of the body to a writer and a
// quorum of receipts ordered by owner ID.
type Certificate struct {
	Writer   string
	Digest   string
	Receipts [Quorum]Receipt
}

// Entry pairs an immutable record with its storage certificate.
type Entry struct {
	Record      Record
	Certificate Certificate
}

type statement struct {
	Ring, Session, Writer, Digest, Owner string
}

func (r *Ring) verifyReceipt(session string, c Certificate, v Receipt) error {
	owners := r.Owners(session, c.Writer)
	if !slices.Contains(owners[:], v.Owner) {
		return errors.New("codex: receipt outside placement")
	}
	return nex.Verify(r.keys[v.Owner], protocol+"/receipt", statement{r.digest, session, c.Writer, c.Digest, v.Owner}, v.Signature)
}

func (r *Ring) verifyCertificate(session string, c Certificate) error {
	if !validID(session) || !validID(c.Writer) || !validID(c.Digest) || c.Receipts[0].Owner >= c.Receipts[1].Owner {
		return errors.New("codex: invalid certificate")
	}
	for _, v := range c.Receipts {
		if err := r.verifyReceipt(session, c, v); err != nil {
			return err
		}
	}
	return nil
}

// Verify checks the pinned storage quorum and exact record bytes. The
// caller independently verifies the author's signature and permissions.
func (r *Ring) Verify(session string, e Entry) error {
	if !e.Record.valid() || e.Record.Writer != e.Certificate.Writer || e.Record.digest() != e.Certificate.Digest {
		return errors.New("codex: mismatched record")
	}
	return r.verifyCertificate(session, e.Certificate)
}
