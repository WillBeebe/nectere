package exchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
	"github.com/WillBeebe/nexum/v3/session"
)

type Command struct {
	Op      string       `json:"op"`
	Peer    string       `json:"peer,omitempty"`
	Profile string       `json:"profile,omitempty"`
	ID      string       `json:"id,omitempty"`
	Fence   int64        `json:"fence,omitempty"`
	Job     *compute.Job `json:"job,omitempty"`
	SHA256  string       `json:"sha256,omitempty"`
	Offset  int64        `json:"offset,omitempty"`
	Length  int          `json:"length,omitempty"`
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
	Available    bool                              `json:"available"`
	Quote        *compute.Quote                    `json:"quote,omitempty"`
	Offer        *compute.Job                      `json:"offer,omitempty"`
	Decision     *compute.Decision                 `json:"decision,omitempty"`
	Approval     *pactum.Approval                  `json:"approval,omitempty"`
	Proof        []byte                            `json:"proof,omitempty"`
	Peers        []PeerStatus                      `json:"peers,omitempty"`
	Data         []byte                            `json:"data,omitempty"`
	EOF          bool                              `json:"eof,omitempty"`
	TotalSize    int64                             `json:"total_size,omitempty"`
	Balances     []compute.ReciprocityBalance      `json:"balances,omitempty"`
	Profiles     map[string][]compute.ProfileQuote `json:"profiles,omitempty"`
	SelectedPeer string                            `json:"selected_peer,omitempty"`
	Receipt      *compute.BilateralReceipt         `json:"receipt,omitempty"`
	Error        string                            `json:"error,omitempty"`
}

type probeState struct {
	incoming, outgoing string
	lastProof          time.Time
}

type endpoint struct {
	config                Config
	keys                  secrets
	bridge                *comlinkbridge.Bridge
	ledger                compute.Store
	authority             *compute.Authority
	reciprocity           *compute.ReciprocityLedger
	mu                    sync.Mutex
	reserveMu             sync.Mutex
	settleMu              sync.Mutex
	incoming, outgoing    string
	lastProof             time.Time
	peerStates            map[string]*probeState
	clock                 func() time.Time
	circuitFn             func() (comlinkbridge.Carrier, string, error)
	circuitForFn          func(string) (comlinkbridge.Carrier, string, error)
	quoteForFn            func(string) (compute.Quote, bool)
	rpcFn                 func(context.Context, string, []byte) ([]byte, error)
	agreementOpenFn       func(context.Context, comlinkbridge.Carrier, map[string]any) ([]byte, error)
	verifyProtocolFn      func(context.Context, comlinkbridge.Carrier, string, compute.Request) error
	beforeLedgerReserveFn func(string)
}

func (e *endpoint) ledgerDB() *sql.DB {
	if e == nil || e.ledger == nil {
		return nil
	}
	if dp, ok := e.ledger.(interface{ DB() *sql.DB }); ok {
		return dp.DB()
	}
	return nil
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

func (e *endpoint) circuitFor(pc PeerConfig) (comlinkbridge.Carrier, string, error) {
	if e.circuitForFn != nil {
		return e.circuitForFn(pc.Peer)
	}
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

func (e *endpoint) peerQuote(peer string) (compute.Quote, bool) {
	if e.quoteForFn != nil {
		return e.quoteForFn(peer)
	}
	if e.bridge == nil {
		return compute.Quote{}, false
	}
	return e.bridge.ComputeQuote(peer)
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
		if e.authority != nil {
			q, err := e.authority.Quote(ctx)
			if err != nil {
				return compute.Quote{}
			}
			return q
		}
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

func (e *endpoint) provide(ctx context.Context, pc PeerConfig, c comlinkbridge.Carrier, call string, m message) (Response, error) {
	var out Response
	var d compute.Decision
	var err error
	switch m.Op {
	case "offer":
		return e.provideOfferForPeer(pc, call, m)
	case "fetch_chunk":
		return e.provideFetchChunk(ctx, pc, m)
	case "approve", "reserve":
		if !e.config.Enabled || m.Job == nil {
			return out, errUnavailable
		}
		if m.SHA256 != "" || m.Offset != 0 || m.Length != 0 || m.Profile != "" {
			return out, errors.New("unexpected compute parameters")
		}
		j := *m.Job
		if err := compute.ValidateJob(j); err != nil {
			return out, err
		}
		if j.Provider != e.config.Machine.ID || j.Request.Owner != pc.Pins.Party.PartyID {
			return out, errors.New("unexpected compute parties")
		}
		if j.Profile == "" {
			return out, errors.New("job outside approved profile")
		}
		prof, err := e.config.ResolveProfile(j.Profile)
		if err != nil {
			return out, errors.New("job outside approved profile")
		}
		if err := prof.Permits(j); err != nil {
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
		var verifyErr error
		if e.verifyProtocolFn != nil {
			verifyErr = e.verifyProtocolFn(ctx, c, call, req)
		} else {
			verifyErr = verifyProtocolWithPeer(ctx, c, pc.Peer, call, req)
		}
		if verifyErr != nil {
			return out, verifyErr
		}
		return e.provideReserve(ctx, pc, j, req)
	case "start", "status", "release":
		if m.SHA256 != "" || m.Offset != 0 || m.Length != 0 || m.Profile != "" {
			return out, errors.New("unexpected compute parameters")
		}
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
	resp := Response{Decision: &d}
	if d.State == compute.Released && (m.Op == "status" || m.Op == "release") {
		if br, ok := e.settleReciprocity(ctx, d); ok {
			resp.Receipt = &br
		}
	}
	return resp, nil
}

func (e *endpoint) provideReserve(ctx context.Context, pc PeerConfig, j compute.Job, req compute.Request) (Response, error) {
	e.reserveMu.Lock()
	defer e.reserveMu.Unlock()

	hasRecip := e.reciprocity != nil && e.config.reciprocityFor(pc) != nil && j.MaxCharge > 0
	var isNewRequest bool
	if j.Paid != nil || hasRecip {
		// An exact replay consumes no new quota or reciprocity credit.
		// Leave identity and conflict checks to Reserve's transaction.
		if _, prior := e.ledger.Status(ctx, j.Request.RequestID); errors.Is(prior, compute.ErrNotFound) {
			isNewRequest = true
		} else if prior != nil {
			return Response{}, prior
		}
	}
	if j.Paid != nil && isNewRequest {
		if err := e.refresh(ctx, *j.Paid); err != nil {
			return Response{}, err
		}
	}
	var reservedCredit bool
	var reserveReceipt *compute.BilateralReceipt
	if hasRecip && isNewRequest {
		br, rerr := e.reciprocity.Reserve(ctx, pc.Pins.Party.PartyID, j.Request.RequestID, uint64(j.MaxCharge), e.keys.Grant)
		if rerr != nil {
			return Response{}, rerr
		}
		reservedCredit = true
		reserveReceipt = &br
		if e.beforeLedgerReserveFn != nil {
			e.beforeLedgerReserveFn(j.Request.RequestID)
		}
	}
	d, err := e.ledger.Reserve(ctx, req)
	if reservedCredit && (err != nil || d.State == compute.Denied) {
		rbCtx, rbCancel := context.WithTimeout(context.Background(), 5*time.Second)
		shouldRelease := err == nil && d.State == compute.Denied
		if err != nil {
			cur, stErr := e.ledger.Status(rbCtx, j.Request.RequestID)
			if errors.Is(stErr, compute.ErrNotFound) || (stErr == nil && cur.State == compute.Denied) {
				shouldRelease = true
			} else if stErr != nil {
				log.Printf("compute reciprocity rollback status check %s: %v", j.Request.RequestID, stErr)
			}
		}
		if shouldRelease {
			if _, relErr := e.reciprocity.Release(rbCtx, pc.Pins.Party.PartyID, j.Request.RequestID, e.keys.Grant); relErr != nil {
				log.Printf("compute reciprocity release after failure %s: %v", j.Request.RequestID, relErr)
			}
		}
		rbCancel()
		reserveReceipt = nil
	}
	if err != nil {
		return Response{}, err
	}
	resp := Response{Decision: &d}
	if reserveReceipt != nil {
		resp.Receipt = reserveReceipt
	} else if d.State == compute.Released && hasRecip {
		if br, ok := e.settleReciprocity(ctx, d); ok {
			resp.Receipt = &br
		}
	}
	return resp, nil
}

func verifyProtocol(ctx context.Context, c comlinkbridge.Carrier, call string, r compute.Request) error {
	return verifyProtocolWithPeer(ctx, c, "", call, r)
}

func verifyProtocolWithPeer(ctx context.Context, c comlinkbridge.Carrier, peerNum, call string, r compute.Request) error {
	if direct, ok := c.(comlinkbridge.DirectAgreementCarrier); ok {
		spec, selfID, peerID, err := direct.ViewAgreementOnCall(ctx, r.ProtocolID, call)
		if err != nil {
			return fmt.Errorf("provider agreement unavailable: %w", err)
		}
		return compute.CheckProtocol(r, spec, peerID, selfID)
	}
	raw, err := c.AgreementViewOnCall(ctx, r.ProtocolID, call)
	if err != nil {
		return fmt.Errorf("provider agreement unavailable: %w", err)
	}
	var v struct {
		Spec nex.ProtocolSpecV3 `json:"spec"`
		View struct {
			ProtocolID string `json:"protocol_id"`
			SpecDigest string `json:"spec_digest"`
		} `json:"view"`
		Self string `json:"self_id"`
		Peer string `json:"peer_id"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	if v.Spec.ProtocolID != "" {
		return compute.CheckProtocol(r, v.Spec, v.Peer, v.Self)
	}
	if v.View.ProtocolID == "" || v.View.SpecDigest == "" {
		return errors.New("compute: agreement view missing protocol spec")
	}
	if v.View.ProtocolID != r.ProtocolID {
		return fmt.Errorf("compute: agreement protocol_id %q != request %q", v.View.ProtocolID, r.ProtocolID)
	}
	if peerNum == "" {
		return errors.New("compute: peer number required to verify pre-finalization agreement")
	}
	peerWhois, err := c.WhoisProfile(ctx, peerNum)
	if err != nil {
		return fmt.Errorf("compute: lookup peer public key: %w", err)
	}
	if peerWhois.Credential == nil || peerWhois.Credential.Owner.Validate() != nil {
		return errors.New("compute: peer credential missing valid owner key")
	}
	peerPub := peerWhois.Credential.Owner
	if v.Peer == "" || peerPub.ID() != v.Peer {
		return fmt.Errorf("compute: agreement peer_id %q != verified peer %q", v.Peer, peerPub.ID())
	}
	hp, ok := c.(interface {
		HandsetPublic(context.Context) (nex.Public, error)
	})
	if !ok {
		return errors.New("compute: carrier cannot resolve local handset public key")
	}
	selfPub, err := hp.HandsetPublic(ctx)
	if err != nil {
		return fmt.Errorf("compute: resolve local handset public key: %w", err)
	}
	if err := selfPub.Validate(); err != nil {
		return fmt.Errorf("compute: invalid local handset public key: %w", err)
	}
	if v.Self == "" || selfPub.ID() != v.Self {
		return fmt.Errorf("compute: agreement self_id %q != handset %q", v.Self, selfPub.ID())
	}
	pt := compute.ProtocolTerms(r)
	terms := pt.Terms
	spec, err := session.TwoPartyWithTerms(peerPub, selfPub, pt.Purpose, pt.Nonce, &terms)
	if err != nil {
		return fmt.Errorf("compute: build expected protocol spec: %w", err)
	}
	if spec.ProtocolID != v.View.ProtocolID {
		return fmt.Errorf("compute: expected protocol_id %q != view %q", spec.ProtocolID, v.View.ProtocolID)
	}
	digest, err := spec.Digest()
	if err != nil {
		return fmt.Errorf("compute: digest expected protocol spec: %w", err)
	}
	if digest != v.View.SpecDigest {
		return fmt.Errorf("compute: agreement spec digest %q != expected %q", v.View.SpecDigest, digest)
	}
	return compute.CheckProtocol(r, spec, peerPub.ID(), selfPub.ID())
}

// Request is the harness-facing API. The provider obtains all executable
// policy from its local config. The requester never supplies a command.
func (e *endpoint) request(ctx context.Context, cmd Command) (Response, error) {
	target := strings.TrimSpace(cmd.Peer)
	wantProfile := strings.TrimSpace(cmd.Profile)

	switch cmd.Op {
	case "balances":
		return e.localBalances(ctx, target, cmd)
	case "profiles":
		return e.localProfiles(target, wantProfile, cmd)
	}

	peers := e.config.AllPeers()
	if (cmd.Op == "availability" || cmd.Op == "paired") && target == "" && len(peers) > 1 {
		return e.multiPeerStatus(cmd.Op, wantProfile, peers), nil
	}

	autoSelected := false
	var pc PeerConfig
	var err error
	if target == "auto" {
		switch cmd.Op {
		case "offer", "reserve", "run", "availability":
			var q compute.Quote
			pc, q, err = e.selectAutoPeer(ctx, wantProfile, cmd.Job)
			if err != nil {
				return Response{}, err
			}
			autoSelected = true
			if cmd.Op == "availability" {
				return Response{Available: true, Quote: &q, SelectedPeer: pc.Pins.Party.PartyID}, nil
			}
			if cmd.Op == "run" {
				return Response{}, errors.New("unsupported operation: use offer, reserve, start, and status")
			}
		default:
			return Response{}, fmt.Errorf("peer auto-selection is not supported for operation %q", cmd.Op)
		}
	} else {
		if target == "" && cmd.Op == "reserve" && cmd.Job != nil && cmd.Job.Provider != "" {
			target = cmd.Job.Provider
		}
		pc, err = e.config.ResolvePeer(target)
		if err != nil {
			return Response{}, err
		}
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
		q, ok := e.peerQuote(pc.Peer)
		if !ok || q.Provider != pc.Pins.Party.PartyID {
			return Response{}, nil
		}
		if wantProfile != "" && !quoteHasProfile(q, wantProfile) {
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
		resp, err := e.requestOffer(ctx, pc, call, cmd)
		if err != nil {
			return Response{}, err
		}
		if autoSelected {
			resp.SelectedPeer = pc.Pins.Party.PartyID
		}
		return resp, nil
	case "fetch_chunk":
		return e.requestFetchChunk(ctx, pc, cmd)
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
		m.Profile = ""
		if remote.Decision != nil {
			checked, err := e.checkDecision(ctx, pc, m, remote)
			if err == nil && autoSelected {
				checked.SelectedPeer = pc.Pins.Party.PartyID
			}
			return checked, err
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
		if e.agreementOpenFn == nil {
			if direct, ok := c.(comlinkbridge.DirectAgreementCarrier); ok {
				pt := compute.ProtocolTerms(r)
				terms := pt.Terms
				protoID, err := direct.OpenAgreementTerms(ctx, call, pt.Purpose, pt.Nonce, &terms)
				if err != nil {
					return Response{}, fmt.Errorf("open protocol: %w", err)
				}
				if protoID == "" {
					return Response{}, errors.New("invalid agreement response")
				}
				r.ProtocolID = protoID
				m.Request = &r
				break
			}
		}
		openAgreement := func(ctx context.Context, cl comlinkbridge.Carrier, args map[string]any) ([]byte, error) {
			return cl.AgreementOpen(ctx, args)
		}
		if e.agreementOpenFn != nil {
			openAgreement = e.agreementOpenFn
		}
		raw, err := openAgreement(ctx, c, compute.AgreementArgs(call, r))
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
	checked, err := e.checkDecision(ctx, pc, m, resp)
	if err == nil && autoSelected {
		checked.SelectedPeer = pc.Pins.Party.PartyID
	}
	return checked, err
}

func (e *endpoint) multiPeerStatus(op, wantProfile string, peers []PeerConfig) Response {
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
			} else if q, ok := e.peerQuote(pc.Peer); ok && q.Provider == pc.Pins.Party.PartyID {
				qCopy := q
				st.Quote = &qCopy
				if wantProfile == "" || quoteHasProfile(q, wantProfile) {
					st.Available = true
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

func (e *endpoint) checkDecision(ctx context.Context, pc PeerConfig, m message, resp Response) (Response, error) {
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
		// ParseDetachedFiles cryptographically verifies both inline evidence/v1
		// and detached evidence-detached/v1 manifests against pc.Pins.Builder.
		if _, err := compute.ParseDetachedFiles(d.Request.Job, d.Result, pc.Pins.Builder); err != nil {
			return Response{}, err
		}
	}
	if resp.Receipt != nil {
		if e.reciprocity == nil || e.config.reciprocityFor(pc) == nil {
			resp.Receipt = nil
			return resp, nil
		}
		if d.Request.Job.MaxCharge < 0 || d.Cost < 0 {
			return Response{}, errors.New("invalid negative job charge or cost")
		}
		maxCharge := uint64(d.Request.Job.MaxCharge)
		switch {
		case d.State == compute.Released && d.Reason == "":
			wantConsumed := min(uint64(d.Cost), maxCharge)
			digest, err := validateBoundSettlementReceipt(*resp.Receipt, m.ID, e.config.Machine.ID, pc.Pins.Party.PartyID, wantConsumed, maxCharge, pc.Pins.Grant)
			if err != nil {
				return Response{}, err
			}
			if wantConsumed > 0 {
				cs, err := e.recordBoundRemoteSettlement(ctx, pc.Pins.Party.PartyID, m.ID, *resp.Receipt, digest, wantConsumed, pc.Pins.Grant)
				if err != nil {
					return Response{}, err
				}
				resp.Receipt = &cs
			}
		case d.State == compute.Granted:
			if err := validateBoundReserveReceipt(*resp.Receipt, m.ID, e.config.Machine.ID, maxCharge, pc.Pins.Grant); err != nil {
				return Response{}, err
			}
		case d.State == compute.Released && d.Reason != "":
			if err := validateBoundReleaseReceipt(*resp.Receipt, m.ID, e.config.Machine.ID, maxCharge, pc.Pins.Grant); err != nil {
				return Response{}, err
			}
		default:
			return Response{}, fmt.Errorf("unexpected receipt for decision state %q", d.State)
		}
	}
	return resp, nil
}
