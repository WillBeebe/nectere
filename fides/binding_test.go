package fides

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestBindingConsent(t *testing.T) {
	principal, _ := nex.NewIdentity()
	worker, _ := nex.NewIdentity()
	other, _ := nex.NewIdentity()
	wp, _ := worker.Public()
	goal := nex.Hash("goal")
	proposal, err := ProposeBinding(principal, wp, goal)
	if err != nil {
		t.Fatal(err)
	}
	if VerifyBinding(proposal) == nil {
		t.Fatal("proposal accepted without worker consent")
	}
	if _, err = AcceptBinding(proposal, other); err == nil {
		t.Fatal("wrong worker accepted")
	}
	b, err := AcceptBinding(proposal, worker)
	if err != nil || VerifyBinding(b) != nil {
		t.Fatal("valid binding rejected", err)
	}
	changed := b
	changed.GoalID = nex.Hash("other")
	if VerifyBinding(changed) == nil {
		t.Fatal("tampering accepted")
	}
	if _, err = ProposeBinding(principal, wp, "invalid"); err == nil {
		t.Fatal("invalid goal accepted")
	}
	if _, _, err = verifyBindings(b.Principal.ID(), []string{nex.Hash(b)}, []IdentityBinding{b}, nil); err == nil {
		t.Fatal("unused binding accepted")
	}
}

func bindingKey(t *testing.T) nex.Identity {
	t.Helper()
	key, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func bindingPublic(t *testing.T, key nex.Identity) nex.Public {
	t.Helper()
	pub, err := key.Public()
	if err != nil {
		t.Fatal(err)
	}
	return pub
}

func signedLink(t *testing.T, principal, worker nex.Identity, goal string) IdentityBinding {
	t.Helper()
	b, err := ProposeBinding(principal, bindingPublic(t, worker), goal)
	if err != nil {
		t.Fatal(err)
	}
	b, err = AcceptBinding(b, worker)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func bindingPin(t *testing.T, h nex.TaskHandoffV3) HandoffPin {
	t.Helper()
	pin := HandoffPin{TaskID: h.Task.ID(), ResultHash: nex.Hash(h.Result)}
	if _, _, err := nex.VerifyTaskHandoffV3(h, nex.TaskHandoffV3Pins{ExpectedTaskID: pin.TaskID, ExpectedResultHash: pin.ResultHash}); err != nil {
		t.Fatal(err)
	}
	return pin
}

func TestBindingProjection(t *testing.T) {
	direct, a, b := fidestest.New(t), fidestest.New(t), fidestest.New(t)
	principal := direct.WorkerKey()
	hd := direct.Handoff(t, 1, nex.TaskAccepted, false)
	ha := a.Handoff(t, 1, nex.TaskRejected, true)
	hb := b.Handoff(t, 1, nex.TaskIncomplete, false)
	other := fidestest.New(t).Handoff(t, 1, nex.TaskAccepted, false)
	batch := []nex.TaskHandoffV3{hd, ha, hb, other}
	pd, pa, pb := bindingPin(t, hd), bindingPin(t, ha), bindingPin(t, hb)
	bindingPin(t, other)
	subject := hd.Claim.WorkerID
	pins, hashes, err := verifyBindings(subject, nil, nil, batch)
	if err != nil || len(pins) != 1 || !pins[pd] || hashes != nil {
		t.Fatal("unbound projection", err)
	}
	x := signedLink(t, principal, a.WorkerKey(), ha.Task.GoalID)
	y := signedLink(t, principal, b.WorkerKey(), hb.Task.GoalID)
	want := []string{nex.Hash(x), nex.Hash(y)}
	slices.Sort(want)
	pins, hashes, err = verifyBindings(subject, []string{want[1], want[0]}, []IdentityBinding{x, y}, batch)
	if err != nil || len(pins) != 3 || !pins[pd] || !pins[pa] || !pins[pb] || !slices.Equal(hashes, want) {
		t.Fatal("linked projection", err)
	}
	reject := func(name string, expected []string, links ...IdentityBinding) {
		t.Helper()
		if pins, hashes, err := verifyBindings(subject, expected, links, batch); err == nil || pins != nil || hashes != nil {
			t.Fatal(name)
		}
	}
	wrong := signedLink(t, principal, a.WorkerKey(), hb.Task.GoalID)
	chain := signedLink(t, a.WorkerKey(), b.WorkerKey(), hb.Task.GoalID)
	reject("cross-goal replay", []string{nex.Hash(wrong)}, wrong)
	reject("unknown principal", []string{nex.Hash(chain)}, chain)
	reject("transitive attribution", []string{nex.Hash(x), nex.Hash(chain)}, x, chain)
	reject("duplicate", []string{nex.Hash(x), nex.Hash(x)}, x, x)
	reject("wrong pin", []string{nex.Hash(y)}, x)
	reject("missing pin", nil, x)
}

// Re-sign a fixture under a test authority we control. The original owner
// key stays private to fidestest.
func bindingAttempt(t *testing.T, f *fidestest.Fixture, owner, worker nex.Identity) nex.TaskHandoffV3 {
	t.Helper()
	ownerPub := bindingPublic(t, owner)
	task := f.Plan(t).Revisions[0].Revision.Tasks[0]
	task.Authority = ownerPub
	h := fidestest.BuildV3Handoff(t, owner, worker, f.WitnessKey(), task, 1, nex.TaskAccepted, false)
	bindingPin(t, h)
	return h
}

func TestBindingAliasSelfGrading(t *testing.T) {
	f := fidestest.New(t)
	owner := bindingKey(t)
	h := bindingAttempt(t, f, owner, f.WorkerKey())
	for role, grader := range map[string]nex.Identity{"reviewer": f.WitnessKey(), "decider": owner} {
		alias := bindingKey(t)
		alias.Signing = grader.Signing
		if bindingPublic(t, alias).ID() == bindingPublic(t, grader).ID() {
			t.Fatal("alias must have a distinct ID")
		}
		t.Run(role+"/principal", func(t *testing.T) {
			link := signedLink(t, alias, f.WorkerKey(), h.Task.GoalID)
			if _, _, err := verifyBindings(link.Principal.ID(), []string{nex.Hash(link)}, []IdentityBinding{link}, []nex.TaskHandoffV3{h}); err == nil {
				t.Fatal("principal graded linked work")
			}
		})

		t.Run(role+"/worker", func(t *testing.T) {
			principal := bindingKey(t)
			second := bindingAttempt(t, fidestest.New(t), bindingKey(t), alias)
			x := signedLink(t, principal, f.WorkerKey(), h.Task.GoalID)
			y := signedLink(t, principal, alias, second.Task.GoalID)
			batch := []nex.TaskHandoffV3{h, second}
			for _, link := range []IdentityBinding{x, y} {
				pins, _, err := verifyBindings(x.Principal.ID(), []string{nex.Hash(link)}, []IdentityBinding{link}, batch)
				if err != nil || len(pins) != 1 {
					t.Fatal("individual link failed", err)
				}
			}
			if _, _, err := verifyBindings(x.Principal.ID(), []string{nex.Hash(x), nex.Hash(y)}, []IdentityBinding{x, y}, batch); err == nil {
				t.Fatal("bound worker graded linked work")
			}
		})
	}
}
