package obligations

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/obligation"
)

type fixture struct {
	Manifest
	t    *testing.T
	keys [3]nex.Identity
}

func setup(t *testing.T) *fixture {
	f := &fixture{t: t}
	f.Spec.Nonce = nex.Hash("test nonce")
	f.Spec.Policy = nex.Hash("test policy")
	for i := range f.keys {
		k, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := k.Public()
		if err != nil {
			t.Fatal(err)
		}
		f.keys[i] = k
		f.Spec.Members = append(f.Spec.Members, pub)
		if i == 2 {
			f.Spec.Referee = pub.ID()
		} else {
			f.Bindings = append(f.Bindings, Binding{"board", nex.Hash(i), pub.ID()})
		}
	}
	return f
}

func (f *fixture) add(actor int, a obligation.Action) string {
	f.t.Helper()
	e, err := obligation.Sign(f.Spec, f.Entries, f.Head, f.keys[actor], a)
	if err != nil {
		f.t.Fatal(err)
	}
	f.Entries = append(f.Entries, e)
	f.Head = e.ID()
	return f.Head
}

func (f *fixture) policy() *Policy {
	f.t.Helper()
	p, err := Verify(f.Manifest)
	if err != nil {
		f.t.Fatal(err)
	}
	return p
}

func TestPriorityReservationAndPendingConsent(t *testing.T) {
	f := setup(t)
	a, b := f.Bindings[0], f.Bindings[1]
	low := &model.TaskRecord{Name: "later", Purpose: "new"}
	high := &model.TaskRecord{Name: "first", Purpose: "urgent"}
	f.add(0, obligation.Action{Kind: obligation.Originate, Terms: Terms(a.Swarm, low), Priority: 1})
	id := f.add(0, obligation.Action{Kind: obligation.Originate, Terms: Terms(a.Swarm, high), Priority: 100})
	p := f.policy()
	if p.Check(a.Swarm, a.Worker, low) == nil || p.Check(a.Swarm, a.Worker, high) != nil ||
		p.Check(a.Swarm, b.Worker, high) == nil || p.Check(a.Swarm, "", low) == nil ||
		p.Check("unprotected", "", nil) != nil {
		t.Fatal("priority, scope or performer ignored")
	}
	f.add(0, obligation.Action{Kind: obligation.Delegate, Duty: id, Peer: b.Member})
	p = f.policy()
	if p.Check(a.Swarm, a.Worker, high) == nil || p.Check(a.Swarm, b.Worker, high) == nil || p.Check(a.Swarm, a.Worker, low) == nil {
		t.Fatal("pending consent changed execution rights")
	}
	f.add(1, obligation.Action{Kind: obligation.Accept, Duty: id})
	p = f.policy()
	if p.Check(a.Swarm, b.Worker, high) != nil || p.Check(a.Swarm, a.Worker, low) != nil {
		t.Fatal("consent failed to move the priority")
	}
	f.add(0, obligation.Action{Kind: obligation.Transfer, Duty: id, Peer: b.Member})
	f.add(1, obligation.Action{Kind: obligation.Assume, Duty: id})
	p = f.policy()
	if p.Check(a.Swarm, b.Worker, high) == nil || p.Check(a.Swarm, b.Worker, &model.TaskRecord{Name: "escape"}) == nil {
		t.Fatal("pending transfer freed capacity before creditor release")
	}
	f.add(0, obligation.Action{Kind: obligation.Release, Duty: id})
	p = f.policy()
	retry := *high
	retry.Assignee, retry.Generation, retry.Status = "changed", 2, "new"
	retry.RequiredWitnesses = []string{"replacement"}
	retry.DissentPolicy = "record"
	if p.Check(a.Swarm, b.Worker, &retry) != nil || p.Check(a.Swarm, a.Worker, high) == nil {
		t.Fatal("retry lost performer binding")
	}
	retry.AcceptanceCriteria = "different"
	if p.Check(a.Swarm, b.Worker, &retry) == nil || Terms("other", high) == Terms(a.Swarm, high) {
		t.Fatal("scope or acceptance criteria unbound")
	}
	f.add(1, obligation.Action{Kind: obligation.Deliver, Duty: id, Evidence: nex.Hash("original")})
	f.add(0, obligation.Action{Kind: obligation.Dispute, Duty: id})
	if f.policy().Check(a.Swarm, b.Worker, high) == nil {
		t.Fatal("awaiting referee")
	}
	f.add(2, obligation.Action{Kind: obligation.Fail, Duty: id, Evidence: nex.Hash("defect")})
	if f.policy().Check(a.Swarm, b.Worker, high) != nil {
		t.Fatal("repair lost reservation")
	}
	f.add(1, obligation.Action{Kind: obligation.Repair, Duty: id, Evidence: nex.Hash("fixed")})
	f.add(0, obligation.Action{Kind: obligation.Confirm, Duty: id})
	f.add(2, obligation.Action{Kind: obligation.Pass, Duty: id, Evidence: nex.Hash("checked")})
	if f.policy().Check(a.Swarm, b.Worker, &retry) != nil {
		t.Fatal("closed repair still consuming capacity")
	}
}

func TestRejectUntrustedOrAmbiguousSchedulingState(t *testing.T) {
	f := setup(t)
	act := obligation.Action{Kind: obligation.Originate, Terms: nex.Hash("same"), Priority: 5}
	f.add(0, act)
	for _, mutate := range []func(*Manifest){
		func(m *Manifest) { m.Head = nex.Hash("fork") },
		func(m *Manifest) { m.Spec.Referee = "" },
		func(m *Manifest) { m.Entries[0].Action.Priority++ },
		func(m *Manifest) { m.Bindings[0].Member = m.Spec.Referee },
		func(m *Manifest) { m.Bindings[0].Worker = m.Spec.Referee },
		func(m *Manifest) { m.Bindings[0].Member = m.Bindings[1].Member },
		func(m *Manifest) { m.Bindings[0].Worker = m.Bindings[1].Worker },
		func(m *Manifest) { m.Bindings[0].Swarm = "other"; m.Bindings[0].Worker = m.Bindings[1].Worker },
		func(m *Manifest) { m.Bindings = nil },
	} {
		m := f.Manifest
		m.Entries = append([]obligation.Entry(nil), f.Entries...)
		m.Bindings = append([]Binding(nil), f.Bindings...)
		mutate(&m)
		if _, err := Verify(m); err == nil {
			t.Fatal("unsafe policy accepted")
		}
	}
	f.add(1, act)
	if _, err := Verify(f.Manifest); err == nil {
		t.Fatal("ambiguous terms accepted")
	}
}
