// Command nectere-obligations stages and inspects immutable scheduling inputs.
// It never opens a manager, signs ledger entries or changes the admitted head.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/obligations"
)

const usage = `usage: nectere-obligations terms -swarm ID < task.json
       nectere-obligations build -store DIR -trust FILE -out FILE
       nectere-obligations verify
       nectere-obligations due -swarm ID -worker PUBLIC_ID
       nectere-obligations check -swarm ID -worker PUBLIC_ID < task.json

verify, due and check read NECTERE_OBLIGATIONS and NECTERE_OBLIGATIONS_SHA256.
Refresh with a new file, new pin and manager restart after signed ledger changes.`

type report struct {
	Head     string `json:"head,omitempty"`
	SHA256   string `json:"sha256,omitempty"`
	Entries  int    `json:"entries,omitempty"`
	Bindings int    `json:"bindings,omitempty"`
	Terms    string `json:"terms,omitempty"`
	Eligible *bool  `json:"eligible,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

func run(args []string, in io.Reader, out io.Writer) error {
	if len(args) == 1 && (args[0] == "--version" || args[0] == "-version" || args[0] == "version") {
		_, err := fmt.Fprintln(out, "nectere-obligations", activeconv.BinaryVersion)
		return err
	}
	if len(args) == 0 {
		return errors.New(usage)
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.SetOutput(io.Discard)
	var store, trust, path, swarm, worker string
	switch args[0] {
	case "build":
		f.StringVar(&store, "store", "", "existing Nexum obligation directory")
		f.StringVar(&trust, "trust", "", "expected spec, head and bindings")
		f.StringVar(&path, "out", "", "new manifest path")
	case "terms", "check", "due":
		f.StringVar(&swarm, "swarm", "", "swarm ID")
		if args[0] != "terms" {
			f.StringVar(&worker, "worker", "", "worker public ID")
		}
	case "verify":
	default:
		return errors.New(usage)
	}
	if f.Parse(args[1:]) != nil || f.NArg() != 0 {
		return errors.New(usage)
	}
	write := json.NewEncoder(out).Encode
	if args[0] == "build" {
		if store == "" || trust == "" || path == "" {
			return errors.New(usage)
		}
		m, err := obligations.Build(store, trust)
		if err != nil {
			return err
		}
		pin, err := obligations.Stage(path, m)
		if err != nil {
			return err
		}
		return write(report{Head: m.Head, SHA256: pin, Entries: len(m.Entries), Bindings: len(m.Bindings)})
	}
	var task model.TaskRecord
	var result report
	if args[0] == "terms" || args[0] == "check" {
		if strings.TrimSpace(swarm) == "" || args[0] == "check" && worker == "" {
			return errors.New(usage)
		}
		const limit = 1 << 20
		b, err := io.ReadAll(io.LimitReader(in, limit+1))
		if err != nil || len(b) > limit || !utf8.Valid(b) {
			return errors.New("invalid or oversized task")
		}
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.DisallowUnknownFields()
		if dec.Decode(&task) != nil || dec.Decode(new(any)) != io.EOF || task.Name == "" || task.Purpose == "" {
			return errors.New("expected one normalized task record")
		}
		result.Terms = obligations.Terms(swarm, &task)
		if args[0] == "terms" {
			return write(result)
		}
	}
	m, err := obligations.Read(os.Getenv(obligations.PathEnv), os.Getenv(obligations.PinEnv))
	if err != nil {
		return err
	}
	p, err := obligations.Verify(m)
	if err != nil {
		return err
	}
	if args[0] == "due" {
		b, err := p.Due(swarm, worker)
		if err != nil {
			return err
		}
		return write(b)
	}
	result.Head, result.Entries, result.Bindings = p.Head(), len(m.Entries), len(m.Bindings)
	if args[0] == "check" {
		if !p.Protects(swarm) {
			return errors.New("swarm is outside the protected scope")
		}
		err := p.Check(swarm, worker, &task)
		allowed := err == nil
		result.Eligible = &allowed
		if err != nil {
			result.Reason = err.Error()
		}
	}
	return write(result)
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
