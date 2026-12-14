package fidescli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/WillBeebe/nectere/fides"
	"github.com/WillBeebe/nexum/v3/nex"
)

// SwarmSigner is supplied only by dag-ctl. It sends a signed proposal, never
// a private key, to the local operator's authenticated Nectere host.
type SwarmSigner func(swarmID, member, principalID string, proposal fides.IdentityBinding) (fides.IdentityBinding, error)

func createFile(path string, value any) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(value)
	return errors.Join(err, f.Close())
}

func generateKey(path string, out io.Writer) error {
	id, err := nex.NewIdentity()
	if err != nil {
		return err
	}
	pub, err := id.Public()
	if err != nil {
		return err
	}
	if err := createFile(path, id); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		PublicID string     `json:"public_id"`
		Public   nex.Public `json:"public"`
	}{pub.ID(), pub})
}

func readKey(path string) (nex.Identity, error) {
	f, err := os.Open(path)
	if err != nil {
		return nex.Identity{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nex.Identity{}, errors.New("expected an owner-only private key file")
	}
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	var key nex.Identity
	if err != nil || len(data) > 4096 || decode(data, &key) != nil {
		return nex.Identity{}, errors.New("invalid local key")
	}
	if _, err := key.Public(); err != nil {
		return nex.Identity{}, errors.New("invalid local key")
	}
	return key, nil
}

// propose takes the worker key and goal only from a verified, pinned handoff.
func propose(pins fides.Pins, r fides.Receipts, key nex.Identity) (fides.IdentityBinding, error) {
	if len(r.Handoffs) != 1 || len(r.Bindings) != 0 {
		return fides.IdentityBinding{}, errors.New("propose requires one directly pinned worker handoff")
	}
	if _, err := fides.ComputeStanding(pins, r); err != nil {
		return fides.IdentityBinding{}, err
	}
	h := r.Handoffs[0]
	for _, pub := range h.Protocol.Spec.Participants {
		if pub.ID() == pins.SubjectID {
			return fides.ProposeBinding(key, pub, h.Task.GoalID)
		}
	}
	return fides.IdentityBinding{}, errors.New("worker absent from protocol")
}

func (o options) accept(signer SwarmSigner, out io.Writer) error {
	var proposal fides.IdentityBinding
	remaining := budget(16 << 10)
	if err := remaining.read(o.proposal, &proposal); err != nil {
		return fmt.Errorf("proposal: %w", err)
	}
	if proposal.Principal.ID() != o.principal || proposal.GoalID != o.goal {
		return errors.New("proposal does not match the approved principal and goal")
	}
	var b fides.IdentityBinding
	var err error
	if o.swarm != "" {
		b, err = signer(o.swarm, o.member, o.principal, proposal)
	} else {
		key, e := readKey(o.key)
		if e != nil {
			return e
		}
		b, err = fides.AcceptBinding(proposal, key)
	}
	if err != nil {
		return err
	}
	if fides.VerifyBinding(b) != nil || b.Principal.ID() != o.principal || b.Worker.ID() != proposal.Worker.ID() || b.GoalID != o.goal {
		return errors.New("invalid countersigned binding")
	}
	return o.emit(out, b, struct {
		SubjectID string   `json:"subject_id"`
		Hashes    []string `json:"binding_hashes"`
	}{o.principal, []string{nex.Hash(b)}})
}

func (o options) emit(out io.Writer, proof, pin any) error {
	if o.pinOut != "" {
		if err := createFile(o.pinOut, pin); err != nil {
			return fmt.Errorf("pin output: %w", err)
		}
	}
	return json.NewEncoder(out).Encode(proof)
}
