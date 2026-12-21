package codex_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

func ExampleMemory() {
	db, err := codex.NewMemory()
	if err != nil {
		panic(err)
	}
	defer db.Close()
	key, err := nex.NewIdentity()
	if err != nil {
		panic(err)
	}
	author, err := key.Public()
	if err != nil {
		panic(err)
	}
	const domain = "example/observation/v1"
	session := nex.Hash([]string{domain, rand.Text(), db.Ring().Digest(), author.ID()})
	message := func(value []byte) []string { return []string{session, author.ID(), nex.Hash(value)} }
	const size = ed25519.SignatureSize
	verify := func(r codex.Record) error {
		if r.Writer != author.ID() || len(r.Body) < size {
			return errors.New("invalid observation")
		}
		return nex.Verify(author, domain, message(r.Body[size:]), r.Body[:size])
	}
	if err := db.Bind(session, []string{author.ID()}, verify); err != nil {
		panic(err)
	}
	value := []byte("42 tests passed")
	body := append(nex.Sign(key, domain, message(value)), value...)
	if _, err := db.Put(context.Background(), codex.Record{Writer: author.ID(), Body: body}); err != nil {
		panic(err)
	}
	entry, err := db.Get(author.ID())
	if err != nil {
		panic(err)
	}
	fmt.Println(string(entry.Record.Body[size:]))
	// Output: 42 tests passed
}
