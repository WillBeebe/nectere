package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/compute"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/pactum"
)

type Command struct {
	Op    string       `json:"op"`
	Peer  string       `json:"peer,omitempty"`
	ID    string       `json:"id,omitempty"`
	Fence int64        `json:"fence,omitempty"`
	Job   *compute.Job `json:"job,omitempty"`
}

type message struct {
	Command
	Request *compute.Request `json:"request,omitempty"`
	Proof   []byte           `json:"proof,omitempty"`
}

type PeerStatus struct {
	PartyID   string         `json:"party_id"`
	Peer      string         `json:"peer"`
	Available bool           `json:"available"`
	Quote     *compute.Quote `json:"quote,omitempty"`
}

type Response struct {
	Available bool              `json:"available"`
	Quote     *compute.Quote    `json:"quote,omitempty"`
	Offer     *compute.Job      `json:"offer,omitempty"`
	Decision  *compute.Decision `json:"decision,omitempty"`
	Approval  *pactum.Approval  `json:"approval,omitempty"`
	Proof     []byte            `json:"proof,omitempty"`
	Peers     []PeerStatus      `json:"peers,omitempty"`
	Error     string            `json:"error,omitempty"`
}

type probeState struct {
	incoming, outgoing string
	lastProof          time.Time
}

type endpoint struct {
	config             Config
	keys               secrets
	bridge             *comlinkbridge.Bridge
	ledger             *compute.Ledger
	authority          *compute.Authority
	mu                 sync.Mutex
	incoming, outgoing string
	lastProof          time.Time
	peerStates         map[string]*probeState
	clock              func() time.Time
	circuitFn          func() (*comlinkbridge.Client, string, error)
	rpcFn              func(context.Context, string, []byte) ([]byte, error)
}

var errUnavailable = errors.New("compute peer unavailable or bidirectional verification pending")

func (e *endpoint) pinsFor(pc PeerConfig) map[string]string {
	p := pc.Pins.Party
	return map[string]string{p.PartyID: p.PublicKey, e.keys.Party.PartyID: e.keys.Party.PublicKey}
}

func (e *endpoint) probeStateLocked(peer string) (string, string, time.Time) {
	if len(e.config.Peers) == 0 {
		return e.incoming, e.outgoing, e.lastProof
	}
	if e.peerStates == nil {
		return "", "", time.Time{}
	}
	st := e.peerStates[peer]
	if st == nil {
		return "", "", time.Time{}
	}
	return st.incoming, st.outgoing, st.lastProof
}

func (e *endpoint) setIncomingLocked(peer, call string) {
	if len(e.config.Peers) == 0 {
		e.incoming = call
		return
	}
	if e.peerStates == nil {
		e.peerStates = make(map[string]*probeState)
	}
	st := e.peerStates[peer]
	if st == nil {
		st = &probeState{}
		e.peerStates[peer] = st
	}
	st.incoming = call
}

func (e *endpoint) setOutgoingLocked(peer, call string, now time.Time) {
	if len(e.config.Peers) == 0 {
		e.outgoing = call
		e.lastProof = now
		return
	}
	if e.peerStates == nil {
		e.peerStates = make(map[string]*probeState)
	}
	st := e.peerStates[peer]
	if st == nil {
		st = &probeState{}
		e.peerStates[peer] = st
	}
	st.outgoing = call
	st.lastProof = now
}

func (e *endpoint) circuitFor(pc PeerConfig) (*comlinkbridge.Client, string, error) {
	if e.circuitFn != nil {
		return e.circuitFn()
	}
	if e.bridge == nil {
		return nil, "", errUnavailable
	}
	c, call, err := e.bridge.ComputeCall(pc.Peer)
	if err != nil {
		return nil, "", err
	}
	snapshot, ok := e.bridge.Federation.CircuitInfo(pc.Peer)
	if !ok || !snapshot.HelloVerified || snapshot.PeerPubID != pc.DaemonID || snapshot.CallID != call || call == "" {
		return nil, "", errUnavailable
	}
	return c, call, nil
}

func (e *endpoint) readyFor(peer, call string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	inc, out, last := e.probeStateLocked(peer)
	return call != "" && out == call && inc == call && time.Since(last) < 30*time.Second
}

func (e *endpoint) quoteFor(peer string) func() compute.Quote {
	return func() compute.Quote {
		// This callback may run as part of heartbeat construction. It never dials.
		if !e.config.Enabled {
			return compute.Quote{}
		}
		e.mu.Lock()
		inc, out, last := e.probeStateLocked(peer)
		ok := inc != "" && out == inc && time.Since(last) < 30*time.Second
		e.mu.Unlock()
		if !ok {
			return compute.Quote{}
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		q, err := e.ledger.Quote(ctx)
		if err != nil {
			return compute.Quote{}
		}
		return q
	}
}

func challenge(call, nonce string) []byte {
	return []byte("nectere/compute/check/v1\x00" + call + "\x00" + nonce)
}

// A paired circuit must pass a signed round trip initiated at each end.
// A new call ID invalidates the previous proof, including after reconnect.
func (e *endpoint) probe(ctx context.Context) error {
	pc, err := e.config.ResolvePeer("")
	if err != nil {
		return err
	}
	return e.probePeer(ctx, pc)
}

func (e *endpoint) probePeer(ctx context.Context, pc PeerConfig) error {
	_, call, err := e.circuitFor(pc)
	if err != nil {
		return err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	id := hex.EncodeToString(nonce[:])
	m := message{Command: Command{Op: "probe", ID: id}, Proof: ed25519.Sign(e.keys.Grant, challenge(call, id))}
	resp, err := e.rpc(ctx, pc, m)
	if err != nil {
		return err
	}
	if !ed25519.Verify(pc.Pins.Grant, challenge(call, id), resp.Proof) {
		return errors.New("invalid peer probe signature")
	}
	e.mu.Lock()
	e.setOutgoingLocked(pc.Peer, call, time.Now())
	e.mu.Unlock()
	return nil
}

func (e *endpoint) rpc(ctx context.Context, pc PeerConfig, m message) (Response, error) {
	var out Response
	m.Peer = ""
	payload, err := json.Marshal(m)
	if err != nil {
		return out, err
	}
	var b []byte
	if e.rpcFn != nil {
		b, err = e.rpcFn(ctx, pc.Peer, payload)
	} else {
		b, err = e.bridge.ComputeRPC(ctx, pc.Peer, payload)
	}
	if err != nil {
		return out, err
	}
	if err = decode(b, &out); err != nil {
		return out, err
	}
	if out.Error != "" {
		return out, errors.New(out.Error)
	}
	return out, nil
}

func (e *endpoint) handle(ctx context.Context, peer, call string, data []byte) ([]byte, error) {
	pc, ok := e.config.PeerByNumber(peer)
	if !ok {
		return nil, errUnavailable
	}
	c, current, err := e.circuitFor(pc)
	if err != nil || current != call {
		return nil, errUnavailable
	}
	var m message
	if err := decode(data, &m); err != nil {
		return nil, errors.New("invalid compute request")
	}
	if m.Peer != "" {
		return nil, errors.New("invalid compute request")
	}
	if m.Op == "probe" {
		if len(m.ID) != 32 || !ed25519.Verify(pc.Pins.Grant, challenge(call, m.ID), m.Proof) {
			return nil, errors.New("invalid compute probe")
		}
		e.mu.Lock()
		e.setIncomingLocked(pc.Peer, call)
		e.mu.Unlock()
		return json.Marshal(Response{Proof: ed25519.Sign(e.keys.Grant, challenge(call, m.ID))})
	}
	if !e.readyFor(pc.Peer, call) {
		return nil, errUnavailable
	}
	resp, err := e.provide(ctx, pc, c, call, m)
	if err != nil {
		return json.Marshal(Response{Error: err.Error()})
	}
	return json.Marshal(resp)
}

func (e *endpoint) provide(ctx context.Context, pc PeerConfig, c *comlinkbridge.Client, call string, m message) (Response, error) {
	var out Response
	var d compute.Decision
	var err error
	switch m.Op {
	case "offer":
		return e.provideOfferForPeer(pc, call, m)
	case "approve", "reserve":
		if !e.config.Enabled || m.Job == nil {
			return out, errUnavailable
		}
		j := *m.Job
		if err := compute.ValidateJob(j); err != nil {
			return out, err
		}
		if j.Provider != e.config.Machine.ID || j.Request.Owner != pc.Pins.Party.PartyID {
			return out, errors.New("unexpected compute parties")
		}
		if err := e.config.Profile.Permits(j); err != nil {
			return out, err
		}
		if m.Op == "approve" {
			// Recover a lost response even after the circuit or the original
			// agreement has expired. An ID alone cannot change the signed job.
			prior, err := e.ledger.Status(ctx, j.Request.RequestID)
			if err == nil {
				if compute.JobDigest(prior.Request.Job) != compute.JobDigest(j) {
					return out, compute.ErrRequestConflict
				}
				return Response{Decision: &prior}, nil
			}
			if !errors.Is(err, compute.ErrNotFound) {
				return out, err
			}
			approval, err := compute.Approve(j, e.keys.Party)
			return Response{Approval: &approval}, err
		}
		if m.Request == nil || compute.JobDigest(m.Request.Job) != compute.JobDigest(j) {
			return out, errors.New("missing or mismatched compute agreement")
		}
		req := *m.Request
		if err := compute.VerifyRequest(req, e.pinsFor(pc)); err != nil {
			return out, err
		}
		if err := verifyProtocol(ctx, c, call, req); err != nil {
			return out, err
		}
		if j.Paid != nil {
			// An exact replay consumes no new quota. Leave identity and
			// conflict checks to Reserve's transaction even on a replay.
			if _, prior := e.ledger.Status(ctx, j.Request.RequestID); errors.Is(prior, compute.ErrNotFound) {
				if err := e.refresh(ctx, *j.Paid); err != nil {
					return out, err
				}
			} else if prior != nil {
				return out, prior
			}
		}
		d, err = e.ledger.Reserve(ctx, req)
	case "start", "status", "release":
		d, err = e.ledger.Status(ctx, m.ID)
		if err != nil {
			return out, err
		}
		if d.Request.Job.Request.Owner != pc.Pins.Party.PartyID {
			return out, errors.New("request does not belong to caller")
		}
		if m.Op == "start" {
			if !e.config.Enabled {
				return out, errUnavailable
			}
			if err := compute.VerifyRequest(d.Request, e.pinsFor(pc)); err != nil {
				return out, err
			}
			d, err = e.authority.Start(ctx, m.ID, m.Fence)
		} else if m.Op == "release" {
			d, err = e.authority.Release(ctx, m.ID)
		}
	default:
		return out, errors.New("unsupported compute operation")
	}
	if err != nil {
		return out, err
	}
	return Response{Decision: &d}, nil
}

func verifyProtocol(ctx context.Context, c *comlinkbridge.Client, call string, r compute.Request) error {
	raw, err := c.CallTool(ctx, "agreement_view", map[string]any{"protocol_id": r.ProtocolID, "call": call})
	if err != nil {
		return fmt.Errorf("provider agreement unavailable: %w", err)
	}
	var v struct {
		Spec nex.ProtocolSpec `json:"spec"`
		Self string           `json:"self_id"`
		Peer string           `json:"peer_id"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	return compute.CheckProtocol(r, v.Spec, v.Peer, v.Self)
}

// Request is the harness-facing API. The provider obtains all executable
// policy from its local config. The requester never supplies a command.
func (e *endpoint) request(ctx context.Context, cmd Command) (Response, error) {
	peers := e.config.AllPeers()
	if (cmd.Op == "availability" || cmd.Op == "paired") && strings.TrimSpace(cmd.Peer) == "" && len(peers) > 1 {
		return e.multiPeerStatus(cmd.Op, peers), nil
	}
	target := strings.TrimSpace(cmd.Peer)
	if target == "" && cmd.Op == "reserve" && cmd.Job != nil && cmd.Job.Provider != "" {
		target = cmd.Job.Provider
	}
	pc, err := e.config.ResolvePeer(target)
	if err != nil {
		return Response{}, err
	}
	if cmd.Op == "availability" && !e.config.Enabled {
		return Response{}, nil
	}
	c, call, err := e.circuitFor(pc)
	if err != nil || !e.readyFor(pc.Peer, call) {
		if cmd.Op == "availability" {
			return Response{}, nil
		}
		return Response{}, errUnavailable
	}
	if cmd.Op == "availability" {
		q, ok := e.bridge.ComputeQuote(pc.Peer)
		if !ok || q.Provider != pc.Pins.Party.PartyID {
			return Response{}, nil
		}
		return Response{Available: true, Quote: &q}, nil
	}
	if cmd.Op == "paired" {
		return Response{Available: true}, nil
	}
	m := message{Command: cmd}
	switch cmd.Op {
	case "offer":
		return e.requestOffer(ctx, pc, call, cmd)
	case "reserve":
		if !e.config.Enabled || cmd.Job == nil {
			return Response{}, errUnavailable
		}
		j := *cmd.Job
		if j.Provider != pc.Pins.Party.PartyID || j.Request.Owner != e.config.Machine.ID {
			return Response{}, errors.New("unexpected job parties")
		}
		a, err := compute.Approve(j, e.keys.Party)
		if err != nil {
			return Response{}, err
		}
		remote, err := e.rpc(ctx, pc, message{Command: Command{Op: "approve", Job: &j}})
		if err != nil {
			return Response{}, err
		}
		m.ID = j.Request.RequestID
		if remote.Decision != nil {
			return e.checkDecision(pc, m, remote)
		}
		if remote.Approval == nil {
			return Response{}, errors.New("missing provider approval")
		}
		agreement, err := compute.Bind(j, []pactum.Approval{a, *remote.Approval}, e.pinsFor(pc))
		if err != nil {
			return Response{}, err
		}
		r := compute.Request{Job: j, Agreement: agreement}
		// The stable nonce and deterministic signatures let Comlink recover the
		// exact stored opening after unknown delivery without a new operation.
		raw, err := c.AgreementOpen(ctx, compute.AgreementArgs(call, r))
		if err != nil {
			return Response{}, fmt.Errorf("open protocol: %w", err)
		}
		var opened struct {
			Agreement struct{ AgreementID string } `json:"agreement"`
		}
		if err = json.Unmarshal(raw, &opened); err != nil || opened.Agreement.AgreementID == "" {
			return Response{}, errors.New("invalid agreement response")
		}
		r.ProtocolID = opened.Agreement.AgreementID
		m.Request = &r
	case "start", "status", "release":
		if cmd.ID == "" || cmd.Job != nil {
			return Response{}, errors.New("expected original request ID")
		}
		if cmd.Op == "start" && (!e.config.Enabled || cmd.Fence <= 0) {
			return Response{}, errors.New("expected enabled profile and grant fence")
		}
	default:
		return Response{}, errors.New("unsupported operation")
	}
	resp, err := e.rpc(ctx, pc, m)
	if err != nil {
		return Response{}, err
	}
	return e.checkDecision(pc, m, resp)
}

func (e *endpoint) multiPeerStatus(op string, peers []PeerConfig) Response {
	sorted := slices.Clone(peers)
	slices.SortFunc(sorted, func(a, b PeerConfig) int {
		return strings.Compare(a.Pins.Party.PartyID, b.Pins.Party.PartyID)
	})
	out := Response{Peers: make([]PeerStatus, 0, len(sorted))}
	for _, pc := range sorted {
		st := PeerStatus{PartyID: pc.Pins.Party.PartyID, Peer: pc.Peer}
		if op == "availability" && !e.config.Enabled {
			out.Peers = append(out.Peers, st)
			continue
		}
		_, call, err := e.circuitFor(pc)
		if err == nil && e.readyFor(pc.Peer, call) {
			if op == "paired" {
				st.Available = true
			} else if e.bridge != nil {
				if q, ok := e.bridge.ComputeQuote(pc.Peer); ok && q.Provider == pc.Pins.Party.PartyID {
					qCopy := q
					st.Available = true
					st.Quote = &qCopy
				}
			}
		}
		if st.Available {
			out.Available = true
		}
		out.Peers = append(out.Peers, st)
	}
	return out
}

func (e *endpoint) checkDecision(pc PeerConfig, m message, resp Response) (Response, error) {
	d := resp.Decision
	if d == nil || d.Request.Job.Request.RequestID != m.ID || d.Request.Job.Request.Owner != e.config.Machine.ID || d.Request.Job.Provider != pc.Pins.Party.PartyID {
		return Response{}, errors.New("wrong provider decision")
	}
	if err := compute.VerifyDecision(*d, pc.Pins.Grant); err != nil {
		return Response{}, err
	}
	if err := compute.VerifyRequest(d.Request, e.pinsFor(pc)); err != nil {
		return Response{}, err
	}
	if m.Job != nil && compute.JobDigest(*m.Job) != compute.JobDigest(d.Request.Job) {
		return Response{}, compute.ErrRequestConflict
	}
	if m.Request != nil && m.Request.ProtocolID != d.Request.ProtocolID {
		return Response{}, compute.ErrRequestConflict
	}
	if m.Op == "start" && d.Fence != m.Fence {
		return Response{}, compute.ErrStaleFence
	}
	if d.State == compute.Released && d.Reason == "" {
		if _, err := compute.VerifyEvidence(d.Request.Job, d.Result, pc.Pins.Builder); err != nil {
			return Response{}, err
		}
	}
	return resp, nil
}
