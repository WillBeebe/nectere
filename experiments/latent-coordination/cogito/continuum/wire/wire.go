// Package wire transfers one selected memory between two local minds. The
// caller owns consent and fact semantics. There is no network transport.
package wire

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Receipt records the verified delivery. Its root identifies the exchange.
// The plaintext signed envelope stays in memory and is discarded.
type Receipt struct {
	Root  string `json:"root"`
	From  string `json:"from"`
	To    string `json:"to"`
	Words int    `json:"words"`
}

type peer struct {
	key nex.Identity
	pub nex.Public
}

// Peers is safe for concurrent exchanges. Each uses a fresh pair of streams.
type Peers struct {
	minds map[string]peer
}

type identities struct {
	Atlas nex.Identity `json:"atlas"`
	Lumen nex.Identity `json:"lumen"`
}

// Open restores the pair pinned to this private application directory. It
// creates both together on first use and never replaces damaged identities.
func Open(dir string) (*Peers, error) {
	if dir == "" {
		return nil, errors.New("wire: missing storage directory")
	}
	private := filepath.Join(dir, "peers")
	if err := os.MkdirAll(private, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(private)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("wire: peers must be a private directory")
	}
	path := filepath.Join(private, "identities.json")
	info, err = os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if err = createPair(private, path); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		info, err = os.Lstat(path)
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 4096 {
		return nil, errors.New("wire: expected a private identity file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var keys identities
	if json.Unmarshal(raw, &keys) != nil {
		return nil, errors.New("wire: invalid identity file")
	}
	a, err := keys.Atlas.Public()
	if err != nil {
		return nil, err
	}
	b, err := keys.Lumen.Public()
	if err != nil {
		return nil, err
	}
	if bytes.Equal(a.Signing, b.Signing) {
		return nil, errors.New("wire: peers must have distinct signing keys")
	}
	return &Peers{minds: map[string]peer{"atlas": {keys.Atlas, a}, "lumen": {keys.Lumen, b}}}, nil
}

func createPair(dir, path string) error {
	a, err := nex.NewIdentity()
	if err != nil {
		return err
	}
	b, err := nex.NewIdentity()
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".new-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(identities{a, b})
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	// Link publishes a complete file without clobbering a concurrent opener.
	return os.Link(f.Name(), path)
}

const maxPayload = (fari.MaxTokensV1 - 1) * 2

var vocabulary = nex.Hash("cogitamus/continuum/v1/teach: nbytes uint16, payload uint16 big-endian, odd tail padded with zero")

func pack(payload []byte) []uint16 {
	words := make([]uint16, 1+(len(payload)+1)/2)
	words[0] = uint16(len(payload))
	for i, b := range payload {
		if i%2 == 0 {
			words[1+i/2] = uint16(b) << 8
		} else {
			words[1+i/2] |= uint16(b)
		}
	}
	return words
}

func matches(words []uint16, payload []byte) bool {
	if len(words) != 1+(len(payload)+1)/2 || int(words[0]) != len(payload) {
		return false
	}
	data := make([]byte, 2*(len(words)-1))
	for i, w := range words[1:] {
		binary.BigEndian.PutUint16(data[2*i:], w)
	}
	return bytes.Equal(payload, data[:len(payload)]) && (len(data) == len(payload) || data[len(payload)] == 0)
}

// Exchange signs 1–8190 opaque bytes as a single Fari teach frame. A receipt
// is returned only after the other endpoint verifies the exact selected bytes.
func (p *Peers) Exchange(from, to string, payload []byte) (Receipt, error) {
	a, okA := p.minds[from]
	b, okB := p.minds[to]
	if !okA || !okB || from == to {
		return Receipt{}, errors.New("wire: expected two distinct known minds")
	}
	if len(payload) == 0 || len(payload) > maxPayload {
		return Receipt{}, errors.New("wire: invalid lesson size")
	}
	call := "continuum-" + rand.Text()
	tx, err := fari.NewV1(call, vocabulary, a.pub, b.pub)
	if err != nil {
		return Receipt{}, err
	}
	rx, err := fari.NewV1(call, vocabulary, a.pub, b.pub)
	if err != nil {
		return Receipt{}, err
	}
	sender := a.pub.ID()
	packet, sent, err := tx.SignAs(sender, a.key, "teach", pack(payload), "")
	if err != nil {
		return Receipt{}, err
	}
	got, err := rx.Open(sender, packet)
	if err != nil {
		return Receipt{}, err
	}
	if got.ID != sent.ID || got.Sender != sender || got.Kind != "teach" || got.Seq != 1 ||
		got.ReplyTo != "" || got.Root != sent.Root || !matches(got.Tokens, payload) {
		return Receipt{}, errors.New("wire: lesson mismatch")
	}
	return Receipt{Root: got.Root, From: from, To: to, Words: len(got.Tokens)}, nil
}
