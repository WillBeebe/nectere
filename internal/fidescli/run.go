// Package fidescli implements the offline fides and dag-ctl standing commands.
package fidescli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nexum/v3/nex"
)

const usage = `usage: fides compute --pins FILE --proofs FILE [evidence flags]
       fides verify (--standing FILE | --publication FILE) --pins FILE --proofs FILE [evidence flags]
       fides keygen --out NEW_PRIVATE_FILE
       fides propose --key PRINCIPAL_KEY --pins WORKER_PINS --proofs HANDOFF
       fides accept --proposal FILE --principal-id ID --goal-id ID --key WORKER_KEY [--pin-out NEW_FILE]
       fides attest --key OBSERVER_KEY --scope-hash SHA256 --revision N --pins FILE --proofs FILE [evidence flags] [--pin-out NEW_FILE]
Evidence flags: repeat --proofs, --appeal and --binding FILE. Add --plan FILE for a signed plan.
Compute and verify also accept --attestation FILE with a separate trusted checkpoint in pins.
Supply independently trusted pins and raw Nexum handoffs or Nectere proof exports.`

type options struct {
	pins, plan, standing, publication, attestation                string
	key, keyOut, pinOut, proposal, principal, goal, swarm, member string
	scope, revision                                               string
	proofs, appeals, bindings                                     []string
}

func Run(args []string, out io.Writer) error { return RunWithSigner(args, out, nil) }

// RunWithSigner allows dag-ctl to perform the explicit local vault operation.
// All other commands use only the supplied files.
func RunWithSigner(args []string, out io.Writer, signer SwarmSigner) error {
	help := usage
	if signer != nil {
		help += "\nFor dag-ctl standing accept, replace --key with --swarm ID --member NAME to use the local worker vault."
	}
	if len(args) == 0 {
		return errors.New(help)
	}
	if args[0] == "--help" || args[0] == "-h" {
		_, err := fmt.Fprintln(out, help)
		return err
	}
	cmd := args[0]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	one := func(name string, dst *string) {
		fs.Func(name, "value", func(s string) error {
			if s == "" || *dst != "" {
				return errors.New("expected one value")
			}
			*dst = s
			return nil
		})
	}
	many := func(name string, dst *[]string) {
		fs.Func(name, "FILE", func(s string) error {
			*dst = append(*dst, s)
			return nil
		})
	}
	var o options
	switch cmd {
	case "keygen":
		one("out", &o.keyOut)
	case "accept":
		one("proposal", &o.proposal)
		one("principal-id", &o.principal)
		one("goal-id", &o.goal)
		one("key", &o.key)
		one("pin-out", &o.pinOut)
		if signer != nil {
			one("swarm", &o.swarm)
			one("member", &o.member)
		}
	case "compute", "verify", "attest", "propose":
		one("pins", &o.pins)
		many("proofs", &o.proofs)
		one("plan", &o.plan)
		many("appeal", &o.appeals)
		many("binding", &o.bindings)
		if cmd == "verify" {
			one("standing", &o.standing)
			one("publication", &o.publication)
		}
		if cmd == "attest" {
			one("scope-hash", &o.scope)
			one("revision", &o.revision)
			one("pin-out", &o.pinOut)
		}
		if cmd == "attest" || cmd == "propose" {
			one("key", &o.key)
		} else {
			one("attestation", &o.attestation)
		}
	default:
		return errors.New(help)
	}
	if err := fs.Parse(args[1:]); errors.Is(err, flag.ErrHelp) {
		_, err := fmt.Fprintln(out, help)
		return err
	} else if err != nil || fs.NArg() != 0 {
		return errors.New(help)
	}
	switch cmd {
	case "keygen":
		if o.keyOut == "" {
			return errors.New(help)
		}
		return generateKey(o.keyOut, out)
	case "accept":
		if o.proposal == "" || o.principal == "" || o.goal == "" ||
			(o.key == "") == (o.swarm == "") || (o.member == "") != (o.swarm == "") {
			return errors.New(help)
		}
		return o.accept(signer, out)
	case "verify":
		if (o.standing == "") == (o.publication == "") {
			return errors.New(help)
		}
	}
	if o.pins == "" || len(o.proofs) == 0 || ((cmd == "attest" || cmd == "propose") && o.key == "") {
		return errors.New(help)
	}
	return o.execute(cmd, out)
}

func (o options) execute(cmd string, out io.Writer) error {
	remaining := budget(32 << 20)
	var pins fides.Pins
	if err := remaining.read(o.pins, &pins); err != nil {
		return fmt.Errorf("pins: %w", err)
	}
	var receipts fides.Receipts
	for i, path := range o.proofs {
		var batch handoffs
		if err := remaining.read(path, &batch); err != nil {
			return fmt.Errorf("proofs file %d: %w", i+1, err)
		}
		receipts.Handoffs = append(receipts.Handoffs, batch...)
	}
	for i, path := range o.appeals {
		var proof nex.AppealProof
		if err := remaining.read(path, &proof); err != nil {
			return fmt.Errorf("appeal file %d: %w", i+1, err)
		}
		receipts.Appeals = append(receipts.Appeals, proof)
	}
	for i, path := range o.bindings {
		var b fides.IdentityBinding
		if err := remaining.read(path, &b); err != nil {
			return fmt.Errorf("binding file %d: %w", i+1, err)
		}
		receipts.Bindings = append(receipts.Bindings, b)
	}
	if o.attestation != "" {
		receipts.Attestation = new(fides.CompletenessAttestation)
		if err := remaining.read(o.attestation, receipts.Attestation); err != nil {
			return fmt.Errorf("attestation: %w", err)
		}
	}
	if o.plan != "" {
		receipts.Plan = new(nex.GoalPlan)
		if err := remaining.read(o.plan, receipts.Plan); err != nil {
			return fmt.Errorf("plan: %w", err)
		}
	}
	switch cmd {
	case "propose", "attest":
		key, err := readKey(o.key)
		if err != nil {
			return err
		}
		if cmd == "propose" {
			b, err := propose(pins, receipts, key)
			if err != nil {
				return err
			}
			return json.NewEncoder(out).Encode(b)
		}
		rev, err := strconv.ParseUint(o.revision, 10, 64)
		if err != nil || rev == 0 || o.scope == "" {
			return errors.New("attest requires --scope-hash and a positive --revision")
		}
		a, err := fides.IssueAttestation(pins, receipts, o.scope, rev, key)
		if err != nil {
			return err
		}
		return o.emit(out, a, a.Pin())
	case "compute":
		s, err := fides.ComputeStanding(pins, receipts)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(s)
	}
	if o.publication != "" {
		var pub fides.Publication
		if err := remaining.read(o.publication, &pub); err != nil {
			return fmt.Errorf("publication: %w", err)
		}
		if err := fides.VerifyPublication(pub, pins, receipts); err != nil {
			return err
		}
	} else {
		var standing fides.Standing
		if err := remaining.read(o.standing, &standing); err != nil {
			return fmt.Errorf("standing: %w", err)
		}
		if err := fides.VerifyStanding(standing, pins, receipts); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(out, "verified")
	return err
}
