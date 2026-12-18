// A local JSONL adapter to the pure Fari 4 follow contract.
package main

import (
	"bufio"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/WillBeebe/fari/wire/fari4"
	"github.com/WillBeebe/fari/wire/fari4/interp"
	"github.com/WillBeebe/fari/wire/fari4/spec"
)

//go:embed follow.fari
var source []byte

func checked() (*spec.ModuleIR, error) {
	mod, err := fari4.CheckWithProfile(source, "follow.fari", spec.DefaultProfile())
	if err != nil {
		return nil, err
	}
	if !mod.Admission.Admitted || !mod.Admission.Rechecked {
		return nil, errors.New("contract failed admission")
	}
	return mod, nil
}

func word(n uint16) interp.Value {
	return interp.BytesVal([]byte{byte(n >> 8), byte(n)})
}

func call(mod *spec.ModuleIR, fn string, args ...interp.Value) (interp.Value, error) {
	r, err := interp.Eval(mod, fn, args, interp.DefaultConfig())
	if err != nil {
		return interp.Value{}, err
	}
	if r.Exit.Tag != spec.ExitNormal || r.Provenance != interp.ProvenanceSimulated || r.Value.Kind != interp.ValCtor {
		return interp.Value{}, fmt.Errorf("%s: unexpected interpreter result", fn)
	}
	return r.Value, nil
}

func selectRow(mod *spec.ModuleIR, line []byte) (*uint16, error) {
	// Decode into pointers to reject JSON null rather than silently reading zero.
	var in []*uint16
	if err := json.Unmarshal(line, &in); err != nil {
		return nil, err
	}
	if len(in) != 2 && len(in) != 5 {
		return nil, errors.New("expected [key, relation] optionally followed by source, relation, value")
	}
	args := make([]interp.Value, len(in))
	for i, v := range in {
		if v == nil {
			return nil, fmt.Errorf("slot %d is null", i)
		}
		args[i] = word(*v)
	}
	fn := "next_node"
	if len(in) == 2 {
		fn = "abstain"
	}
	v, err := call(mod, fn, args...)
	if err != nil {
		return nil, err
	}
	if v.Variant == "None" && len(v.Elems) == 0 {
		return nil, nil
	}
	if v.Variant != "Some" || len(v.Elems) != 1 || v.Elems[0].Kind != interp.ValBytes || len(v.Elems[0].Bytes) != 2 {
		return nil, errors.New("expected Option<NodeId>")
	}
	id := binary.BigEndian.Uint16(v.Elems[0].Bytes)
	return &id, nil
}

func run(in io.Reader, out io.Writer) error {
	mod, err := checked()
	if err != nil {
		return err
	}
	sc, enc := bufio.NewScanner(in), json.NewEncoder(out)
	for i := 1; sc.Scan(); i++ {
		v, err := selectRow(mod, sc.Bytes())
		if err != nil {
			return fmt.Errorf("line %d: %w", i, err)
		}
		if err := enc.Encode(v); err != nil {
			return err
		}
	}
	return sc.Err()
}

func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
