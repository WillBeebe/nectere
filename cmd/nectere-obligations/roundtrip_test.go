//go:build darwin || linux

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	transfer "github.com/WillBeebe/comlink/obligations"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/obligations"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/initiative"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/obligation"
)

func requireRoundTrip(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// One private initiative, two independent stores, three signing authorities.
// Only the member's worker process changes. It never acquires a signing key.
func TestInitiativeAcrossComlinkAndNectere(t *testing.T) {
	const swarm, score = "sound-check", "C--G-C--"
	task := &model.TaskRecord{Name: "rests", Purpose: "Count the rests in " + score, AcceptanceCriteria: "Return the decimal count of hyphens."}
	other := &model.TaskRecord{Name: "mix", Purpose: "Schedule a new session"}
	policy := nex.Hash("count-rests/v1")
	spec := obligation.Spec{Nonce: circuit.RandomID(), Policy: policy}
	member := func() nex.Identity {
		t.Helper()
		id, err := nex.NewIdentity()
		requireRoundTrip(t, err)
		pub, err := id.Public()
		requireRoundTrip(t, err)
		spec.Members = append(spec.Members, pub)
		return id
	}
	owner, performer, referee := member(), member(), member()
	ownerID, performerID := spec.Members[0].ID(), spec.Members[1].ID()
	spec.Referee = spec.Members[2].ID()

	agenda := initiative.New()
	inquiry := holdDraft(t, agenda, ownerID, obligations.Terms(swarm, task))
	proposal, err := agenda.Proposal(inquiry, 90)
	requireRoundTrip(t, err)
	home, err := obligation.Open(t.TempDir(), spec)
	requireRoundTrip(t, err)
	remoteDir := t.TempDir()
	remote, err := obligation.Open(remoteDir, spec)
	requireRoundTrip(t, err)
	appendAt := func(store *obligation.Store, head string, signer nex.Identity, a obligation.Action) string {
		t.Helper()
		e, err := store.Append(head, signer, a)
		requireRoundTrip(t, err)
		return e.ID()
	}
	duty := appendAt(home, "", owner, proposal)
	offer := appendAt(home, duty, owner, obligation.Action{Kind: obligation.Delegate, Duty: duty, Peer: performerID})
	accepted := appendAt(home, offer, performer, obligation.Action{Kind: obligation.Accept, Duty: duty})

	// The referee independently opens the task and work commitments for each
	// attempt. An unavailable opening must never produce a capacity charge.
	review := func(store *obligation.Store, head, kind, work string) string {
		t.Helper()
		sent := appendAt(store, head, performer, obligation.Action{Kind: kind, Duty: duty, Evidence: nex.Hash(work)})
		confirmed := appendAt(store, sent, owner, obligation.Action{Kind: obligation.Confirm, Duty: duty})
		entries, _, err := store.Load()
		requireRoundTrip(t, err)
		verdict, err := obligation.AssessCommitted(spec, entries, confirmed, duty, policy, func(terms, delivery string) (bool, error) {
			if terms != obligations.Terms(swarm, task) || work == "" || delivery != nex.Hash(work) {
				return false, obligation.ErrInvalid
			}
			return work == strconv.Itoa(strings.Count(score, "-")), nil
		})
		requireRoundTrip(t, err)
		return appendAt(store, confirmed, referee, verdict)
	}
	charge := review(home, accepted, obligation.Deliver, "4")
	carryRange(t, spec, home, remote, "", charge)
	entries, _, err := remote.Load()
	requireRoundTrip(t, err)
	requireRoundTrip(t, agenda.Reconcile(inquiry, spec, entries, charge))
	if agenda.Items[inquiry].Outcome != "open" {
		t.Fatal("false confirmation closed the initiative")
	}

	// The receiving operator independently binds new processes to the same
	// members. Use one data directory across successive policy activations.
	ownerWorker, replacement := nex.Hash("owner process"), nex.Hash("replacement process")
	bindings := []obligations.Binding{
		{Swarm: swarm, Worker: ownerWorker, Member: ownerID},
		{Swarm: swarm, Worker: replacement, Member: performerID},
	}
	dataDir := t.TempDir()
	admit := func(head string, check func(*obligations.Policy)) {
		t.Helper()
		dir := t.TempDir()
		trust, out := filepath.Join(dir, "trust.json"), filepath.Join(dir, "manifest.json")
		b, err := json.Marshal(map[string]any{"spec": spec, "head": head, "bindings": bindings})
		requireRoundTrip(t, err)
		requireRoundTrip(t, os.WriteFile(trust, b, 0600))
		var buf bytes.Buffer
		requireRoundTrip(t, run([]string{"build", "-store", remoteDir, "-trust", trust, "-out", out}, nil, &buf))
		var built report
		requireRoundTrip(t, json.Unmarshal(buf.Bytes(), &built))
		manifest, err := os.ReadFile(out)
		requireRoundTrip(t, err)
		if bytes.Contains(manifest, []byte(agenda.Items[inquiry].Draft)) || bytes.Contains(manifest, []byte(score)) {
			t.Fatal("private draft or task opening in scheduling manifest")
		}
		t.Setenv(obligations.PathEnv, out)
		t.Setenv(obligations.PinEnv, built.SHA256)
		p, release, err := obligations.Activate(dataDir)
		requireRoundTrip(t, err)
		defer release()
		if !p.Protects(swarm) || p.Head() != head {
			t.Fatal("missing admitted policy")
		}
		check(p)
	}
	due := func(worker string) obligations.Balance {
		t.Helper()
		var buf bytes.Buffer
		requireRoundTrip(t, run([]string{"due", "-swarm", swarm, "-worker", worker}, nil, &buf))
		if strings.Contains(buf.String(), score) || strings.Contains(buf.String(), performerID) || strings.Contains(buf.String(), ownerID) {
			t.Fatal("operator balance disclosed identities or task text")
		}
		var b obligations.Balance
		requireRoundTrip(t, json.Unmarshal(buf.Bytes(), &b))
		return b
	}
	admit(charge, func(p *obligations.Policy) {
		if b := due(ownerWorker); b.Head != charge || len(b.Unpaid) != 1 || b.Unpaid[0] != charge || len(b.Active) != 1 || strings.Join(b.Active[0].Roles, ",") != "creditor,owner" {
			t.Fatal(b)
		}
		if b := due(replacement); len(b.Unpaid) != 0 || b.Priority != 90 || len(b.Active) != 1 || b.Active[0].Status != obligation.Broken || b.Active[0].Duty != duty || strings.Join(b.Active[0].Roles, ",") != "performer" {
			t.Fatal(b)
		}
		if err := p.Check(swarm, ownerWorker, other); !errors.Is(err, obligation.ErrCapacity) {
			t.Fatalf("charge lost on handoff: %v", err)
		}
		if p.Check(swarm, replacement, other) == nil {
			t.Fatal("replacement skipped the priority repair")
		}
		requireRoundTrip(t, p.Check(swarm, replacement, task))
	})
	oldPath, oldPin := os.Getenv(obligations.PathEnv), os.Getenv(obligations.PinEnv)

	// A denied claim spends nothing. The referee attests to a distinct lost
	// slot, then checks the repair. Send only the new suffix back home.
	slot := nex.Hash("consumed slot 17")
	paid := appendAt(remote, charge, referee, obligation.Action{Kind: obligation.Forfeit, Duty: charge, Evidence: slot})
	settled := review(remote, paid, obligation.Repair, "5")
	admit(settled, func(p *obligations.Policy) {
		if b := due(ownerWorker); b.Head != settled || len(b.Unpaid) != 0 || len(b.Active) != 0 {
			t.Fatal(b)
		}
		requireRoundTrip(t, p.Check(swarm, ownerWorker, other))
		requireRoundTrip(t, p.Check(swarm, replacement, other))
	})
	// The old manifest still has a valid hash and signatures. Reinstalling
	// it would restore a paid charge and reopen already repaired work.
	t.Setenv(obligations.PathEnv, oldPath)
	t.Setenv(obligations.PinEnv, oldPin)
	if _, release, err := obligations.Activate(dataDir); !errors.Is(err, obligation.ErrStale) {
		if release != nil {
			release()
		}
		t.Fatalf("expected rejection of stale policy, got %v", err)
	}
	carryRange(t, spec, remote, home, charge, settled)
	entries, _, err = home.Load()
	requireRoundTrip(t, err)
	requireRoundTrip(t, agenda.Reconcile(inquiry, spec, entries, settled))
	if it := agenda.Items[inquiry]; it.State != "settled" || it.Outcome != "accept" || it.BookHead != settled {
		t.Fatal("the verified repair did not reach the original agenda")
	}
	state, err := obligation.Verify(spec, entries, settled)
	requireRoundTrip(t, err)
	history := state.Relations[obligation.Pair{Creditor: ownerID, Performer: performerID}]
	if history.Repaired != 1 || history.FalseConfirmations != 1 || history.Failed != 1 ||
		state.Charges[charge].Spent != slot || state.Duties[duty].Priority != 90 {
		t.Fatal("settlement changed the original priority or erased its consequences")
	}
}

func holdDraft(t *testing.T, a *initiative.Agenda, owner, terms string) string {
	t.Helper()
	now := time.Unix(0, 0).UTC()
	packet := nex.Hash("session notes")
	inquiry, err := a.Next(owner, "", initiative.Signal{Revision: packet}, packet, now)
	requireRoundTrip(t, err)
	requireRoundTrip(t, a.Reserve(owner, inquiry, now))
	trigger := initiative.Trigger{Kind: "source", Ref: "score"}
	q := initiative.Question{Ask: "How many beats are silent?", Stakes: "Leave space in the mix.", Stop: "Verify the count.", When: trigger}
	requireRoundTrip(t, a.Decide(inquiry.ID, initiative.Decision{Action: "open", Reason: "Check the arrangement.", Question: &q}, now))
	next, err := a.Next(owner, inquiry.ID, initiative.Signal{Event: trigger, Revision: nex.Hash("score revision")}, nex.Hash("rehearsal"), now)
	requireRoundTrip(t, err)
	requireRoundTrip(t, a.Reserve(owner, next, now))
	requireRoundTrip(t, a.Decide(next.ID, initiative.Decision{Action: "draft", Reason: "The score arrived.", Draft: "Check the rests before mixing."}, now))
	requireRoundTrip(t, a.Hold(inquiry.ID, nex.Hash("counting task"), terms))
	return inquiry.ID
}

// A fresh in-process call each way, with phone keys separate from ledger keys.
func carryRange(t *testing.T, spec obligation.Spec, src, dst *obligation.Store, base, approved string) {
	t.Helper()
	authority, err := circuit.NewIdentity()
	requireRoundTrip(t, err)
	phone := func(number string) (nex.Identity, circuit.Credential) {
		t.Helper()
		id, err := circuit.NewIdentity()
		requireRoundTrip(t, err)
		pub, err := id.Public()
		requireRoundTrip(t, err)
		cred, err := circuit.Mint(authority, strings.Repeat(number, 128), pub)
		requireRoundTrip(t, err)
		return id, cred
	}
	a, caller := phone("a")
	b, callee := phone("b")
	x, err := circuit.Ephemeral()
	requireRoundTrip(t, err)
	y, err := circuit.Ephemeral()
	requireRoundTrip(t, err)
	dial := circuit.Packet{
		Kind: "comlink.circuit", Type: "dial", Epoch: circuit.RandomID(), Call: circuit.RandomID(),
		From: caller.Number, To: callee.Number, Seq: 1, Key: x.PublicKey().Bytes(),
	}
	dial.Sign(a)
	ring, err := circuit.Open(caller, callee, dial)
	requireRoundTrip(t, err)
	answer := circuit.Packet{
		Kind: dial.Kind, Type: "answer", Epoch: dial.Epoch, Call: dial.Call,
		From: callee.Number, To: caller.Number, Seq: 1, Previous: ring.Head, Key: y.PublicKey().Bytes(),
	}
	answer.Sign(b)
	call, err := circuit.Apply(ring, answer)
	requireRoundTrip(t, err)
	ka, err := circuit.Key(x, answer.Key, call)
	requireRoundTrip(t, err)
	kb, err := circuit.Key(y, dial.Key, call)
	requireRoundTrip(t, err)
	entries, head, err := src.Load()
	requireRoundTrip(t, err)
	packets, want, sent, err := transfer.Seal(call, ka, a, spec, entries, base, head)
	requireRoundTrip(t, err)
	ack, _, err := transfer.Receive(call, kb, b, packets, spec, base, approved, dst)
	requireRoundTrip(t, err)
	_, err = transfer.OpenReceipt(sent, ka, ack, want)
	requireRoundTrip(t, err)
}
