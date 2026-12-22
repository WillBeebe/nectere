package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nexum/v3/nex"
)

const offerProofDomain = "nectere/compute/offer/v1\x00"

type offerProofFields struct {
	Call       string `json:"call"`
	Nonce      string `json:"nonce"`
	JobDigest  string `json:"job_digest"`
	Provider   string `json:"provider"`
	Owner      string `json:"owner"`
	Expiration string `json:"expiration"`
}

// NewJob builds a fresh public compute.Job from the provider's local profile
// configuration. It discloses only the public job shape (never executable,
// directory, or key material) and validates the job against the profile.
func NewJob(c Config) (compute.Job, error) {
	return NewJobForPeer(c, "")
}

// NewJobForPeer builds a fresh public compute.Job addressed to a specific
// configured peer (or the sole configured peer when peer is empty).
func NewJobForPeer(c Config, peer string) (compute.Job, error) {
	return NewJobForPeerProfile(c, peer, "")
}

// NewJobForPeerProfile builds a fresh public compute.Job for a named profile
// (or the sole configured profile when profile is empty) addressed to peer.
func NewJobForPeerProfile(c Config, peer, profile string) (compute.Job, error) {
	pc, err := c.ResolvePeer(peer)
	if err != nil {
		return compute.Job{}, err
	}
	prof, err := c.ResolveProfile(profile)
	if err != nil {
		return compute.Job{}, err
	}
	return newJobForPeerProfileAt(c, pc, prof, time.Now())
}

func newJobAt(c Config, now time.Time) (compute.Job, error) {
	pc, err := c.ResolvePeer("")
	if err != nil {
		return compute.Job{}, err
	}
	prof, err := c.ResolveProfile("")
	if err != nil {
		return compute.Job{}, err
	}
	return newJobForPeerProfileAt(c, pc, prof, now)
}

func newJobForPeerAt(c Config, pc PeerConfig, now time.Time) (compute.Job, error) {
	prof, err := c.ResolveProfile("")
	if err != nil {
		return compute.Job{}, err
	}
	return newJobForPeerProfileAt(c, pc, prof, now)
}

func newJobForPeerProfileAt(c Config, pc PeerConfig, prof compute.Profile, now time.Time) (compute.Job, error) {
	s := prof.Spec
	const maxTimeout = (1<<63 - 1) / int64(time.Second)
	if s.TimeoutSeconds <= 0 || int64(s.TimeoutSeconds) > maxTimeout {
		return compute.Job{}, errors.New("invalid compute profile timeout")
	}
	if int64(s.CPUPercent) > 1<<50 || s.MemoryBytes%(1<<20) != 0 {
		return compute.Job{}, errors.New("invalid compute profile resources")
	}
	cpuMilli := int64(s.CPUPercent) * 10
	memMiB := s.MemoryBytes >> 20
	if !c.usesMultiProfileMode() {
		if c.Machine.CPUMilli != cpuMilli || c.Machine.MemoryMiB != memMiB || len(c.Machine.Accelerators) != 0 || len(s.Accelerators) != 0 {
			return compute.Job{}, errors.New("requested resources differ from worker limits")
		}
	} else {
		if cpuMilli > c.Machine.CPUMilli || memMiB > c.Machine.MemoryMiB || !profileAcceleratorsFitMachine(s.Accelerators, c.Machine) {
			return compute.Job{}, errors.New("profile exceeds machine inventory")
		}
	}
	var accels []fabrica.AcceleratorRequirement
	if len(s.Accelerators) > 0 {
		accels = make([]fabrica.AcceleratorRequirement, len(s.Accelerators))
		for i, a := range s.Accelerators {
			accels[i] = fabrica.AcceleratorRequirement{
				Model:      a.Model,
				Count:      a.Count,
				MinVRAMMiB: a.MinVRAMMiB,
			}
		}
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return compute.Job{}, err
	}
	id := hex.EncodeToString(nonce[:])
	job := compute.Job{
		Request: fabrica.ReserveRequest{
			RequestID:       id,
			Owner:           pc.Pins.Party.PartyID,
			AllowedMachines: []string{c.Machine.ID},
			CPUMilli:        cpuMilli,
			MemoryMiB:       memMiB,
			Accelerators:    accels,
			DurationSeconds: int64(s.TimeoutSeconds),
			MaxBudget:       prof.MaxCharge,
		},
		TaskID:        nex.Hash("compute/" + id),
		Generation:    1,
		Provider:      c.Machine.ID,
		Profile:       prof.Name,
		Isolation:     prof.Isolation,
		ProfileDigest: s.Digest(s.Workspace),
		Outputs:       slices.Clone(prof.Outputs),
		MaxCharge:     prof.MaxCharge,
		Deadline:      now.UTC().Truncate(time.Second).Add(time.Duration(s.TimeoutSeconds) * time.Second),
	}
	if err := compute.ValidateJob(job); err != nil {
		return compute.Job{}, err
	}
	if err := prof.Permits(job); err != nil {
		return compute.Job{}, err
	}
	return job, nil
}

func (e *endpoint) now() time.Time {
	if e.clock != nil {
		return e.clock()
	}
	return time.Now()
}

func validOfferNonce(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func offerProofPayload(call, nonce string, job compute.Job) ([]byte, error) {
	if call == "" || !validOfferNonce(nonce) {
		return nil, errors.New("invalid offer proof binding")
	}
	digest := compute.JobDigest(job)
	if digest == "" || job.Provider == "" || job.Request.Owner == "" || job.Deadline.IsZero() {
		return nil, errors.New("invalid offer proof job")
	}
	raw, err := json.Marshal(offerProofFields{
		Call:       call,
		Nonce:      nonce,
		JobDigest:  digest,
		Provider:   job.Provider,
		Owner:      job.Request.Owner,
		Expiration: job.Deadline.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(offerProofDomain)+len(raw))
	out = append(out, offerProofDomain...)
	out = append(out, raw...)
	return out, nil
}

func (e *endpoint) provideOffer(call string, m message) (Response, error) {
	pc, err := e.config.ResolvePeer("")
	if err != nil {
		return Response{}, err
	}
	return e.provideOfferForPeer(pc, call, m)
}

func (e *endpoint) provideOfferForPeer(pc PeerConfig, call string, m message) (Response, error) {
	if !e.config.Enabled {
		return Response{}, errUnavailable
	}
	if m.Fence != 0 || m.Job != nil || m.Request != nil || len(m.Proof) != 0 || m.Peer != "" || m.SHA256 != "" || m.Offset != 0 || m.Length != 0 {
		return Response{}, errors.New("unexpected offer parameters")
	}
	if !validOfferNonce(m.ID) {
		return Response{}, errors.New("invalid compute offer nonce")
	}
	if len(e.keys.Grant) != ed25519.PrivateKeySize {
		return Response{}, errors.New("compute grant key unavailable")
	}
	prof, err := e.config.ResolveProfile(m.Profile)
	if err != nil {
		return Response{}, err
	}
	now := e.now()
	job, err := newJobForPeerProfileAt(e.config, pc, prof, now)
	if err != nil {
		return Response{}, err
	}
	if job.Provider != e.config.Machine.ID || job.Request.Owner != pc.Pins.Party.PartyID {
		return Response{}, errors.New("unexpected compute parties")
	}
	if !job.Deadline.After(now.UTC()) {
		return Response{}, errors.New("expired compute offer")
	}
	payload, err := offerProofPayload(call, m.ID, job)
	if err != nil {
		return Response{}, err
	}
	return Response{
		Offer: &job,
		Proof: ed25519.Sign(e.keys.Grant, payload),
	}, nil
}

func (e *endpoint) requestOffer(ctx context.Context, pc PeerConfig, call string, cmd Command) (Response, error) {
	if !e.config.Enabled {
		return Response{}, errUnavailable
	}
	if cmd.ID != "" || cmd.Fence != 0 || cmd.Job != nil || cmd.SHA256 != "" || cmd.Offset != 0 || cmd.Length != 0 {
		return Response{}, errors.New("unexpected offer parameters")
	}
	wantProfile := strings.TrimSpace(cmd.Profile)
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return Response{}, err
	}
	nonce := hex.EncodeToString(raw[:])
	resp, err := e.rpc(ctx, pc, message{Command: Command{Op: "offer", ID: nonce, Profile: wantProfile}})
	if err != nil {
		return Response{}, err
	}
	checked, err := e.checkOffer(pc, call, nonce, resp)
	if err != nil {
		return Response{}, err
	}
	if wantProfile != "" && checked.Offer.Profile != wantProfile {
		return Response{}, errors.New("provider offer profile mismatch")
	}
	return checked, nil
}

func (e *endpoint) checkOffer(pc PeerConfig, call, nonce string, resp Response) (Response, error) {
	if resp.Offer == nil || len(resp.Proof) != ed25519.SignatureSize ||
		resp.Available || resp.Quote != nil || resp.Decision != nil || resp.Approval != nil || resp.Error != "" || len(resp.Peers) != 0 ||
		len(resp.Data) != 0 || resp.EOF || resp.TotalSize != 0 || len(resp.Balances) != 0 || len(resp.Profiles) != 0 || resp.SelectedPeer != "" || resp.Receipt != nil {
		return Response{}, errors.New("invalid compute offer response")
	}
	if len(pc.Pins.Grant) != ed25519.PublicKeySize {
		return Response{}, errors.New("invalid compute provider grant pin")
	}
	j := *resp.Offer
	j.Outputs = slices.Clone(j.Outputs)
	j.Request.AllowedMachines = slices.Clone(j.Request.AllowedMachines)
	j.Request.Accelerators = slices.Clone(j.Request.Accelerators)
	if j.Paid != nil {
		paidCopy := *j.Paid
		j.Paid = &paidCopy
	}
	if err := compute.ValidateJob(j); err != nil {
		return Response{}, err
	}
	if j.Provider != pc.Pins.Party.PartyID || j.Request.Owner != e.config.Machine.ID {
		return Response{}, errors.New("unexpected offer parties")
	}
	if !j.Deadline.After(e.now().UTC()) {
		return Response{}, errors.New("expired compute offer")
	}
	payload, err := offerProofPayload(call, nonce, j)
	if err != nil {
		return Response{}, err
	}
	if !ed25519.Verify(pc.Pins.Grant, payload, resp.Proof) {
		return Response{}, errors.New("invalid compute offer signature")
	}
	j.Deadline = j.Deadline.UTC()
	return Response{Offer: &j}, nil
}
