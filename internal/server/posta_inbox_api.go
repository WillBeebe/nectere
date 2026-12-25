package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/posta"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
	"github.com/WillBeebe/nectere/v2/internal/postaconfig"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"
)

const (
	maxPostaBodyBytes    = 128 << 10
	postaSyncTimeout     = 2 * time.Minute
	postaSyncSendLimit   = 50
	postaOperatorID      = "local-operator"
	defaultPostaListSize = 200

	// Built-in continuations for invitations that no typed workflow owns.
	postaWorkflowManual   = "manual_review"
	postaWorkflowLiveCall = "comlink_live_call"
	postaPolicyRevision   = "nectere/posta-inbox/v1"
)

// PostaContinueFunc runs the named workflow's own checks for an accepted
// invitation. The operation has already been revalidated.
type PostaContinueFunc func(ctx context.Context, op posta.ContinuationOperation) (any, error)

// PostaRuntime lets the embedding process supply Posta parts. When Service is
// nil, the server opens one only if the operator's settings file enables it.
type PostaRuntime struct {
	Service *posta.Service // Not closed by the server.
	Courier *posta.Courier

	// Workflows is keyed by continuation workflow kind.
	Workflows map[string]PostaContinueFunc

	// Live and Consent report current Comlink state. Both are needed before a
	// live call ticket can be issued. ForumInput supplies the operator's own
	// discovery input for contacts bound to a Forum listing.
	Live       func(ctx context.Context) (map[string]bool, error)
	Consent    func(ctx context.Context, comlinkNumber, operationID string) (bool, error)
	ForumInput func(ctx context.Context) ([]byte, error)
}

type postaInbox struct {
	PostaRuntime
	dataDir string
	reason  string // Why Service is nil.
	watcher *posta.Watcher
	cancel  context.CancelFunc
	owned   bool
	stop    sync.Once
	syncMu  sync.Mutex
}

// openPostaInbox never fails server startup: a bad settings file or keyring
// leaves Posta off with a reason, and everything else keeps working.
func openPostaInbox(dataDir string, rt PostaRuntime) *postaInbox {
	p := &postaInbox{PostaRuntime: rt, dataDir: dataDir, reason: "disabled"}
	if p.Service != nil {
		return p
	}
	cfg, err := postaconfig.Load(dataDir)
	if err != nil {
		p.reason = "invalid_settings"
		log.Printf("[nectere/posta] not started reason=%s", p.reason)
		return p
	}
	if !cfg.Enabled {
		return p
	}
	if err := p.open(cfg); err != nil {
		p.reason = "open_failed"
		log.Printf("[nectere/posta] not started reason=%s", p.reason)
	}
	return p
}

func (p *postaInbox) open(cfg postaconfig.Config) error {
	pub, err := cfg.Public()
	if err != nil {
		return err
	}
	priv, err := cfg.Private()
	if err != nil {
		return err
	}
	var keys posta.KeyProvider
	if priv != nil {
		keys = posta.NewStaticKeyProvider(priv)
	}
	svc, err := posta.OpenService(posta.Config{
		Enabled: true, SpoolDir: cfg.SpoolDir, KeyringDir: cfg.KeyringDir(),
		CheckpointPath: cfg.KeyringCheckpoint(), ServiceCheckpointPath: cfg.ServiceCheckpoint(),
		LocalIdentityID: pub.ID, LocalIdentityPub: pub, Keys: keys, Logger: postaLogger{},
	})
	if err != nil {
		return err
	}
	fail := func(err error) error { return errors.Join(err, svc.Close()) }
	if cfg.SSH.Binary != "" {
		hosts := make(map[string]libposta.PublicIdentity, len(cfg.DropHosts))
		for alias, path := range cfg.DropHosts {
			if hosts[alias], err = libposta.LoadPublicIdentity(path); err != nil {
				return fail(err)
			}
		}
		p.Courier, err = posta.NewCourier(svc, &posta.SSHClient{
			Binary: cfg.SSH.Binary, ConfigFile: cfg.SSH.ConfigFile, AllowNewConnection: cfg.SSH.AllowNewConnection,
		}, hosts)
		if err != nil {
			return fail(err)
		}
	}
	if !cfg.PauseWatcher {
		ctx, cancel := context.WithCancel(context.Background())
		w := posta.NewWatcher(svc)
		if err := w.Start(ctx); err != nil {
			cancel()
			return fail(err)
		}
		p.watcher, p.cancel = w, cancel
	}
	p.Service, p.owned, p.reason = svc, true, ""
	return nil
}

func (s *Server) closePosta() {
	if s.cfg.MCP != nil {
		s.cfg.MCP.SetPostaInboxProvider(nil)
	}
	p := s.posta
	if p == nil || !p.owned {
		return
	}
	p.stop.Do(func() {
		if p.watcher != nil {
			p.cancel()
			p.watcher.Stop()
		}
		_ = p.Service.Close()
	})
}

type postaLogger struct{}

// LogPostaEvent receives static codes and counts only; see posta.RedactedLogger.
func (postaLogger) LogPostaEvent(event, reason string, _ map[string]string) {
	log.Printf("[nectere/posta] event=%s reason=%s", event, reason)
}

func (s *Server) registerPostaRoutes() {
	for _, rt := range []struct {
		pat string
		fn  func(http.ResponseWriter, *http.Request, *posta.Service)
	}{
		{"GET /api/inbox/invitations/{id}", s.handleShowInvitation},
		{"POST /api/inbox/invitations/{id}/open", s.handleOpenInvitation},
		{"POST /api/inbox/invitations/{id}/decide", s.handleDecideInvitation},
		{"POST /api/inbox/invitations/{id}/continue", s.handleContinueInvitation},
		{"POST /api/inbox/invitations/sync", s.handlePostaSync},
		{"GET /api/posta/contacts", s.handlePostaContacts},
		{"POST /api/posta/contacts", s.handlePostaContactChange},
		{"POST /api/posta/invite", s.handlePostaInvite},
		{"GET /api/posta/outbox", s.handlePostaOutbox},
		{"POST /api/posta/outbox/{id}/{action}", s.handlePostaOutboxAction},
		{"POST /api/posta/receive", s.handlePostaReceive},
		{"POST /api/posta/exchange", s.handlePostaExchange},
	} {
		s.mux.HandleFunc(rt.pat, s.auth(func(w http.ResponseWriter, r *http.Request) {
			if !s.requirePostaOperator(w, r) {
				return
			}
			if s.posta.Service == nil {
				writePostaErr(w, http.StatusServiceUnavailable, s.posta.reason, "Posta is not running on this machine")
				return
			}
			rt.fn(w, r, s.posta.Service)
		}))
	}
	// These two also answer while Posta is off, so callers can say so.
	s.mux.HandleFunc("GET /api/inbox/invitations", s.auth(s.handleListInvitations))
	s.mux.HandleFunc("GET /api/posta/status", s.auth(s.handlePostaStatus))
	if s.cfg.MCP != nil {
		s.cfg.MCP.SetPostaInboxProvider(s.posta.mcpView)
	}
}

// requirePostaOperator admits only the local operator, for reads as well as
// changes. It applies the question inbox checks (no exec tokens, no member
// headers, same origin) and then also refuses verified agent conversations.
func (s *Server) requirePostaOperator(w http.ResponseWriter, r *http.Request) bool {
	conv, ok := s.authenticateInboxMutation(w, r)
	if !ok {
		return false
	}
	if conv != "" {
		writeErr(w, http.StatusForbidden, "human authorization required")
		return false
	}
	return true
}

func writePostaErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error": msg, "code": code})
}

// postaErrors maps service errors to fixed text, so paths, peers and message
// contents in wrapped errors are not repeated.
var postaErrors = []struct {
	err    error
	status int
	code   string
	msg    string
}{
	{posta.ErrServiceDisabled, http.StatusServiceUnavailable, "disabled", "Posta is off"},
	{posta.ErrServiceClosed, http.StatusServiceUnavailable, "stopped", "Posta is shutting down"},
	{posta.ErrHumanActorRequired, http.StatusForbidden, "human_required", "human authorization required"},
	{posta.ErrNotFound, http.StatusNotFound, "not_found", "not found"},
	{posta.ErrCASMismatch, http.StatusConflict, "revision_conflict", "this item changed since you last read it"},
	{libposta.ErrExpired, http.StatusGone, "expired", "this invitation has expired"},
	{posta.ErrReviewCopyExpired, http.StatusGone, "review_copy_expired", "the private review copy has expired; ask the sender to send it again"},
	{posta.ErrReplyNeedsOpen, http.StatusConflict, "open_first", "open the invitation before you reply"},
	{posta.ErrDuplicateLogicalReq, http.StatusConflict, "duplicate_request", "another copy of this request was already accepted"},
	{posta.ErrKeyLocked, http.StatusLocked, "key_locked", "your Posta key is locked"},
	{posta.ErrNeedsTrustRefresh, http.StatusConflict, "trust_refresh_needed", "check this contact's key again before continuing"},
	{posta.ErrTrustBlocked, http.StatusForbidden, "trust_blocked", "this contact's key is not trusted for this action"},
	{posta.ErrReviewOnlyMode, http.StatusConflict, "review_only", "Posta was restored from a backup and is read-only until you finish the review"},
	{posta.ErrClockRollback, http.StatusConflict, "clock_rollback", "the system clock moved backwards; correct it and try again"},
	{posta.ErrQuotaExceeded, http.StatusTooManyRequests, "quota_full", "the Posta queue is full"},
	{posta.ErrTerminalState, http.StatusConflict, "already_decided", "this item is already final"},
	{posta.ErrIllegalTransition, http.StatusConflict, "not_allowed_now", "that action is not available in the current state"},
	{posta.ErrOperatorAction, http.StatusConflict, "operator_action", "finish this contact's setup first: check the saved Comlink number and host alias"},
	{posta.ErrRefused, http.StatusBadGateway, "refused", "the other side did not accept the message"},
	{posta.ErrPeerUnavailable, http.StatusConflict, "peer_unavailable", "this contact is not available for a live call now"},
	{posta.ErrConsentRequired, http.StatusConflict, "consent_required", "a live call needs current consent from this contact"},
	{posta.ErrPolicyDenied, http.StatusForbidden, "policy_denied", "local policy does not allow this"},
	{posta.ErrConflict, http.StatusConflict, "conflict", "this conflicts with a saved record"},
	{keyring.ErrPinNotFound, http.StatusNotFound, "contact_not_pinned", "this contact has no pinned key"},
	{keyring.ErrOperatorConfirmation, http.StatusConflict, "confirmation_mismatch", "the confirmation does not match the saved key"},
	{keyring.ErrKeyPreviouslyRevoked, http.StatusConflict, "key_revoked", "this key was revoked before and cannot be used again"},
	{keyring.ErrRePinRequired, http.StatusConflict, "repin_needed", "check a new key with this contact and pin it"},
	{keyring.ErrInvalidRotation, http.StatusBadRequest, "invalid_rotation", "the key change statement is not valid"},
	{keyring.ErrNonMonotonicGeneration, http.StatusConflict, "stale_key", "a newer key is already saved for this contact"},
	{keyring.ErrRollbackDetected, http.StatusConflict, "review_only", "the saved keys are older than their checkpoint; review them before continuing"},
	{keyring.ErrPinConflict, http.StatusConflict, "key_conflict", "a different key is already saved for this contact"},
	{os.ErrExist, http.StatusConflict, "file_exists", "that file already exists"},
	{os.ErrNotExist, http.StatusBadRequest, "file_unavailable", "that folder does not exist"},
	{os.ErrPermission, http.StatusBadRequest, "file_unavailable", "that file cannot be written"},
	{posta.ErrInvalidConfig, http.StatusBadRequest, "invalid_request", "the request is not valid"},
	{libposta.ErrInvalidInvitation, http.StatusBadRequest, "invalid_invitation", "the invitation is not valid"},
	{libposta.ErrTranscriptDisallowed, http.StatusBadRequest, "invalid_invitation", "each text field must be a single line, and chat transcripts are not allowed"},
	{libposta.ErrUnknownProfile, http.StatusBadRequest, "unknown_profile", "this kind of invitation is not supported"},
	{libposta.ErrInvalidProfile, http.StatusBadRequest, "invalid_profile", "the invitation does not match its workflow's format"},
	{libposta.ErrInvalidIdentity, http.StatusBadRequest, "invalid_identity", "the public identity is not valid"},
}

func (s *Server) writePostaFailure(w http.ResponseWriter, r *http.Request, err error) {
	for _, e := range postaErrors {
		if !errors.Is(err, e.err) {
			continue
		}
		body := map[string]any{"error": e.msg, "code": e.code}
		// A locked key also reaches decisions as a trust failure. Say which it is.
		if e.code == "trust_blocked" {
			if st, sErr := s.posta.Service.Status(r.Context()); sErr == nil && st.KeyLocked {
				e.status = http.StatusLocked
				body["error"], body["code"] = "your Posta key is locked", "key_locked"
			}
		}
		if e.status == http.StatusConflict && r.PathValue("id") != "" {
			if it, gErr := s.posta.Service.GetInboxItem(r.Context(), r.PathValue("id")); gErr == nil {
				body["current_revision"], body["current_state"] = it.Revision, it.State
			}
		}
		writeJSON(w, e.status, body)
		return
	}
	writePostaErr(w, http.StatusInternalServerError, "internal", "Posta could not complete the request")
}

// decodePostaBody rejects unknown fields, so a caller cannot believe that
// something like actor_is_human or auto_accept had an effect.
func decodePostaBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPostaBodyBytes))
	if err != nil {
		writeDecodeErr(w, err, "invalid request body")
		return false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return true
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid request body")
		return false
	}
	return true
}

// invitationView is sealed-envelope metadata plus what the local contact book
// says about the sender. It never contains message contents.
type invitationView struct {
	posta.InboxItem
	ContactName     string   `json:"contact_name,omitempty"`
	ContactVerified bool     `json:"contact_verified"`
	Blocked         string   `json:"blocked,omitempty"`
	Actions         []string `json:"actions"`
	// Operation is the accepted work, once there is any.
	Operation *posta.ContinuationOperation `json:"operation,omitempty"`
}

func undecided(state string) bool {
	return state == policy.DecisionReceived || state == policy.DecisionOpenedReview || state == policy.DecisionDeferred
}

func accepted(state string) bool {
	return state == policy.DecisionAcceptedOffline || state == policy.DecisionAcceptedLive
}

func finishedOperation(state string) bool {
	return state == "completed" || state == "failed" || state == "cancelled"
}

func viewInvitation(it posta.InboxItem, contacts map[string]posta.ContactRecord, st posta.ServiceStatus) invitationView {
	c, known := contacts[it.SenderID]
	v := invitationView{InboxItem: it, ContactName: c.DisplayName, Actions: []string{}}
	v.ContactVerified = known && c.Approved && c.Status == posta.ContactStatusApproved
	switch {
	case st.ReviewOnlyMode:
		v.Blocked = "review_only"
	case st.ClockRollbackPaused:
		v.Blocked = "clock_rollback"
	case !v.ContactVerified:
		v.Blocked = "contact_not_approved"
	case it.NeedsTrustRefresh:
		v.Blocked = "trust_refresh_needed"
	case st.KeyLocked:
		v.Blocked = "key_locked"
	case it.State == policy.DecisionOpenedReview && !it.HasActiveReviewCopy:
		v.Blocked = "review_copy_expired"
	}
	switch it.State {
	case policy.DecisionReceived, policy.DecisionDeferred:
		if v.Blocked == "" {
			v.Actions = append(v.Actions, "open")
		}
		if v.Blocked == "" && it.State == policy.DecisionReceived {
			v.Actions = append(v.Actions, "defer")
		}
	case policy.DecisionOpenedReview:
		if v.Blocked == "" {
			v.Actions = append(v.Actions, "open", "defer", "accept")
		}
	case policy.DecisionAcceptedOffline, policy.DecisionAcceptedLive:
		if v.Blocked == "" {
			v.Actions = append(v.Actions, "continue")
		}
	}
	if undecided(it.State) && !st.ReviewOnlyMode && !st.ClockRollbackPaused {
		v.Actions = append(v.Actions, "decline")
	}
	return v
}

func (s *Server) invitationView(ctx context.Context, svc *posta.Service, it posta.InboxItem) (invitationView, error) {
	views, _, err := s.invitationViews(ctx, svc, []posta.InboxItem{it})
	if err != nil {
		return invitationView{}, err
	}
	return views[0], nil
}

func (s *Server) invitationViews(ctx context.Context, svc *posta.Service, items []posta.InboxItem) ([]invitationView, posta.ServiceStatus, error) {
	st, err := svc.Status(ctx)
	if err != nil {
		return nil, st, err
	}
	list, err := svc.ListContacts(ctx)
	if err != nil {
		return nil, st, err
	}
	contacts := make(map[string]posta.ContactRecord, len(list))
	for _, c := range list {
		contacts[c.ContactID] = c
	}
	views := make([]invitationView, 0, len(items))
	for _, it := range items {
		v := viewInvitation(it, contacts, st)
		if it.OperationID != "" {
			if op, err := svc.GetContinuation(ctx, it.OperationID); err == nil {
				v.Operation = &op
				if finishedOperation(op.State) {
					v.Actions = slices.DeleteFunc(v.Actions, func(a string) bool { return a == "continue" })
				}
			}
		}
		views = append(views, v)
	}
	return views, st, nil
}

func (s *Server) handleListInvitations(w http.ResponseWriter, r *http.Request) {
	if !s.requirePostaOperator(w, r) {
		return
	}
	svc := s.posta.Service
	if svc == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "reason": s.posta.reason, "invitations": []any{}, "count": 0, "pending": 0})
		return
	}
	q := r.URL.Query()
	contact, state := queryFirst(q, "contact"), queryFirst(q, "state")
	// Undecided items are bounded by quota. They come first, soonest deadline on
	// top, so a long history can never hide them.
	items, err := svc.ListInbox(r.Context(), posta.ListInboxFilter{SenderID: contact})
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	pending := len(items)
	slices.SortStableFunc(items, func(a, b posta.InboxItem) int { return a.EffectiveExpiresAt.Compare(b.EffectiveExpiresAt) })
	rest := posta.ListInboxFilter{SenderID: contact, States: []string{policy.DecisionAcceptedOffline, policy.DecisionAcceptedLive}}
	if queryBool(q, "include_decided") || state != "" {
		rest.States, rest.IncludeTerminal = nil, true
	}
	decided, err := svc.ListInbox(r.Context(), rest)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	slices.Reverse(decided)
	for _, it := range decided {
		if !undecided(it.State) {
			items = append(items, it)
		}
	}
	if state != "" {
		items = slices.DeleteFunc(items, func(it posta.InboxItem) bool { return it.State != state })
	}
	truncated := len(items) > defaultPostaListSize
	if truncated {
		items = items[:defaultPostaListSize]
	}
	views, st, err := s.invitationViews(r.Context(), svc, items)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	if state == "" && !queryBool(q, "include_decided") {
		views = slices.DeleteFunc(views, func(v invitationView) bool { return v.Operation != nil && finishedOperation(v.Operation.State) })
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled": true, "invitations": views, "count": len(views), "pending": pending, "truncated": truncated,
		"key_locked": st.KeyLocked, "review_only": st.ReviewOnlyMode, "clock_rollback": st.ClockRollbackPaused,
	})
}

func (s *Server) handleShowInvitation(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	it, err := svc.GetInboxItem(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	v, err := s.invitationView(r.Context(), svc, it)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"invitation": v})
}

type openInvitationBody struct {
	ExpectedRevision *int64 `json:"expected_revision"`
	RequestID        string `json:"request_id"`
}

func (s *Server) handleOpenInvitation(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	var b openInvitationBody
	if !decodePostaBody(w, r, &b) {
		return
	}
	if b.ExpectedRevision == nil || strings.TrimSpace(b.RequestID) == "" {
		writeErr(w, http.StatusBadRequest, "expected_revision and request_id are required")
		return
	}
	res, err := svc.OpenInvitation(r.Context(), posta.OpenRequest{
		EnvelopeID: r.PathValue("id"), ActorIsHuman: true, ExpectedRevision: b.ExpectedRevision, RequestID: b.RequestID,
	})
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	v, err := s.invitationView(r.Context(), svc, res.Item)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"invitation": v, "message": res.Opened.Invitation, "route": res.Route,
		"first_open": res.ConsumedOriginal, "review_copy_expires_at": res.ReviewCopyExpiresAt,
	})
}

type decideInvitationBody struct {
	Decision         string                  `json:"decision"`
	ExpectedRevision *int64                  `json:"expected_revision"`
	RequestID        string                  `json:"request_id"`
	Operation        *posta.OperationBinding `json:"operation,omitempty"`
	Reply            *decideReplyBody        `json:"reply,omitempty"`
}

type decideReplyBody struct {
	RouteID string `json:"route_id,omitempty"`
	Summary string `json:"summary,omitempty"`
}

var postaDecisions = map[string]string{
	"defer":          policy.DecisionDeferred,
	"decline":        policy.DecisionDeclined,
	"accept_offline": policy.DecisionAcceptedOffline,
	"accept_live":    policy.DecisionAcceptedLive,
}

func (s *Server) handleDecideInvitation(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	var b decideInvitationBody
	if !decodePostaBody(w, r, &b) {
		return
	}
	target, ok := postaDecisions[b.Decision]
	if !ok {
		writeErr(w, http.StatusBadRequest, "decision must be defer, decline, accept_offline, or accept_live")
		return
	}
	if b.ExpectedRevision == nil || strings.TrimSpace(b.RequestID) == "" {
		writeErr(w, http.StatusBadRequest, "expected_revision and request_id are required")
		return
	}
	req := posta.DecisionRequest{
		EnvelopeID: r.PathValue("id"), TargetState: target, ExpectedRevision: *b.ExpectedRevision,
		RequestID: b.RequestID, ActorIsHuman: true,
	}
	if accepted(target) {
		it, err := svc.GetInboxItem(r.Context(), req.EnvelopeID)
		if err != nil {
			s.writePostaFailure(w, r, err)
			return
		}
		if req.OperationBinding = bindInvitation(it, target, b.Operation); req.OperationBinding == nil {
			writePostaErr(w, http.StatusConflict, "workflow_inputs_required",
				"this invitation belongs to a named workflow; accept it there, or pass the operation values that workflow computed")
			return
		}
	} else if b.Operation != nil {
		writeErr(w, http.StatusBadRequest, "operation applies only when you accept")
		return
	}
	if b.Reply != nil {
		// The operator is asking for this one reply; it is queued, not sent.
		req.ReplyIntent = &posta.ReplyIntentInput{
			RouteID: b.Reply.RouteID, Summary: b.Reply.Summary, ReplyPolicyEnabled: true, EnqueueImmediately: true,
		}
	}
	res, err := svc.DecideInvitation(r.Context(), req)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	v, err := s.invitationView(r.Context(), svc, res.Item)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"invitation": v, "idempotent_replay": res.IdempotentReplay, "operation": res.Operation, "queued_reply": res.OutboxItem,
	})
}

// bindInvitation ties an acceptance to the exact envelope. Typed profiles carry
// their own pinned inputs, which only their workflow can compute, so those need
// explicit values. It returns nil when they are missing.
func bindInvitation(it posta.InboxItem, target string, given *posta.OperationBinding) *posta.OperationBinding {
	switch it.RouteTarget {
	case "manual_legacy", "contact_review", "reply_handoff":
		if given != nil {
			return given
		}
	default:
		if given == nil || given.WorkflowKind == "" || given.InputDigestsHash == "" || given.PolicyRevision == "" ||
			given.WorkflowKind == postaWorkflowManual || given.WorkflowKind == postaWorkflowLiveCall {
			return nil
		}
		return given
	}
	kind := postaWorkflowManual
	if target == policy.DecisionAcceptedLive {
		kind = postaWorkflowLiveCall
	}
	sum := sha256.Sum256([]byte(postaPolicyRevision + "\x00" + kind + "\x00" + it.EnvelopeDigest))
	return &posta.OperationBinding{
		WorkflowKind: kind, InputDigestsHash: "sha256:" + hex.EncodeToString(sum[:]),
		PolicyRevision: postaPolicyRevision, ContinuationTarget: it.SenderID,
	}
}

type continueInvitationBody struct {
	OperationID string `json:"operation_id"`
	// Outcome records how a started continuation ended. Without it, continue
	// starts the next step.
	Outcome   string `json:"outcome,omitempty"`
	Reference string `json:"reference,omitempty"`
}

func (s *Server) handleContinueInvitation(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	var b continueInvitationBody
	if !decodePostaBody(w, r, &b) {
		return
	}
	ctx := r.Context()
	it, err := svc.GetInboxItem(ctx, r.PathValue("id"))
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	if !accepted(it.State) || it.OperationID == "" {
		s.writePostaFailure(w, r, posta.ErrIllegalTransition)
		return
	}
	// The caller must name the operation it reviewed.
	if b.OperationID != it.OperationID {
		writePostaErr(w, http.StatusConflict, "operation_mismatch", "operation_id does not match this invitation")
		return
	}
	op, err := svc.GetContinuation(ctx, it.OperationID)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	builtIn := op.WorkflowKind == postaWorkflowManual || op.WorkflowKind == postaWorkflowLiveCall
	if b.Outcome != "" {
		if !builtIn {
			writePostaErr(w, http.StatusConflict, "workflow_owns_state", "this workflow records its own outcome")
			return
		}
		if !slices.Contains([]string{"completed", "failed", "cancelled"}, b.Outcome) {
			writeErr(w, http.StatusBadRequest, "outcome must be completed, failed, or cancelled")
			return
		}
		if op.State != "running" {
			s.writePostaFailure(w, r, posta.ErrIllegalTransition)
			return
		}
		op, err = svc.UpdateContinuationState(ctx, op.OperationID, "running", b.Outcome, b.Reference)
		if err != nil {
			s.writePostaFailure(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"operation": op})
		return
	}
	if op, err = svc.RevalidateContinuation(ctx, op.OperationID, op.PolicyRevision, op.InputDigestsHash); err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	var result any
	switch op.WorkflowKind {
	case postaWorkflowManual:
		// The operator does the work. Claim it so that it is started only once.
		op, err = svc.UpdateContinuationState(ctx, op.OperationID, "pending", "running", "")
	case postaWorkflowLiveCall:
		result, err = s.beginPostaLiveCall(ctx, svc, op)
	default:
		run := s.posta.Workflows[op.WorkflowKind]
		if run == nil {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error": "continue this one from its own workflow; nothing was started", "code": "workflow_not_connected", "operation": op,
			})
			return
		}
		result, err = run(ctx, op)
	}
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	if cur, gErr := svc.GetContinuation(ctx, op.OperationID); gErr == nil {
		op = cur
	}
	writeJSON(w, http.StatusOK, map[string]any{"operation": op, "result": result})
}

// beginPostaLiveCall issues a ticket for the normal Comlink call path. It never dials.
func (s *Server) beginPostaLiveCall(ctx context.Context, svc *posta.Service, op posta.ContinuationOperation) (any, error) {
	if s.posta.Live == nil || s.posta.Consent == nil {
		return nil, posta.ErrPeerUnavailable
	}
	var forumInput []byte
	if s.posta.ForumInput != nil {
		var err error
		if forumInput, err = s.posta.ForumInput(ctx); err != nil {
			return nil, posta.ErrPeerUnavailable
		}
	}
	return svc.BeginLiveCall(ctx, posta.LiveCallRequest{
		OperationID: op.OperationID, PolicyRevision: op.PolicyRevision, InputDigestsHash: op.InputDigestsHash,
		ActorIsHuman: true, ForumInput: forumInput, Live: s.posta.Live, Consent: s.posta.Consent,
	})
}

type postaSyncBody struct {
	DryRun        bool     `json:"dry_run"`
	Send          bool     `json:"send"`
	PullContacts  []string `json:"pull_contacts,omitempty"`
	PullDropHosts []string `json:"pull_drop_hosts,omitempty"`
}

// handlePostaSync does one pass. It contacts another machine only when the
// caller asks it to send or pull.
func (s *Server) handlePostaSync(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	var b postaSyncBody
	if !decodePostaBody(w, r, &b) {
		return
	}
	network := b.Send || len(b.PullContacts)+len(b.PullDropHosts) > 0
	if b.DryRun {
		due, err := svc.ListDueOutbox(r.Context(), postaSyncSendLimit)
		if err != nil {
			s.writePostaFailure(w, r, err)
			return
		}
		if !b.Send {
			due = nil
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"dry_run": true, "would_send": nonNilSlice(due), "would_pull_contacts": nonNilSlice(b.PullContacts),
			"would_pull_drop_hosts": nonNilSlice(b.PullDropHosts), "sending_configured": s.posta.Courier != nil,
		})
		return
	}
	if network && s.posta.Courier == nil {
		writePostaErr(w, http.StatusConflict, "sending_not_configured", "no approved SSH client is configured, so nothing was sent or pulled")
		return
	}
	if !s.posta.syncMu.TryLock() {
		writePostaErr(w, http.StatusConflict, "sync_running", "a sync is already running")
		return
	}
	defer s.posta.syncMu.Unlock()
	ctx, cancel := context.WithTimeout(r.Context(), postaSyncTimeout)
	defer cancel()
	body := map[string]any{}
	if b.Send {
		rep, err := s.posta.Courier.DeliverDue(ctx, postaSyncSendLimit)
		if err != nil {
			s.writePostaFailure(w, r, err)
			return
		}
		body["sent"] = rep
	}
	var pulled posta.PullReport
	pullFailures := 0
	pull := func(rep posta.PullReport, err error) {
		pulled.Admitted += rep.Admitted
		pulled.Duplicates += rep.Duplicates
		pulled.Acked += rep.Acked
		pulled.Failed += rep.Failed
		if err != nil {
			pullFailures++
		}
	}
	for _, id := range b.PullContacts {
		pull(s.posta.Courier.PullFromContact(ctx, id))
	}
	for _, alias := range b.PullDropHosts {
		pull(s.posta.Courier.PullFromDropHost(ctx, alias))
	}
	if len(b.PullContacts)+len(b.PullDropHosts) > 0 {
		body["pulled"], body["pull_sources_failed"] = pulled, pullFailures
	}
	rep, err := svc.ReconcileOnce(ctx)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	body["reconciled"] = rep
	writeJSON(w, http.StatusOK, body)
}

func (s *Server) handlePostaStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requirePostaOperator(w, r) {
		return
	}
	svc := s.posta.Service
	if svc == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "reason": s.posta.reason})
		return
	}
	st, err := svc.Status(r.Context())
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled": true, "status": st, "sending_configured": s.posta.Courier != nil,
		"watcher_paused":        s.posta.owned && s.posta.watcher == nil,
		"live_calls_configured": s.posta.Live != nil && s.posta.Consent != nil,
	})
}

func (s *Server) handlePostaContacts(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	list, err := svc.ListContacts(r.Context())
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	out := make([]posta.ContactTrustSummary, 0, len(list))
	for _, c := range list {
		sum, err := svc.InspectContactTrust(r.Context(), c.ContactID)
		if err != nil {
			sum = posta.ContactTrustSummary{Contact: c, StatusLabel: "key_unavailable"}
		}
		out = append(out, sum)
	}
	writeJSON(w, http.StatusOK, map[string]any{"contacts": out, "count": len(out)})
}

type postaContactBody struct {
	Action    string `json:"action"` // pin, rotate, update, refresh, or revoke
	ContactID string `json:"contact_id"`
	DryRun    bool   `json:"dry_run"`

	// All but update need the fingerprint the operator checked with the contact.
	ExpectedFingerprint string                     `json:"expected_fingerprint,omitempty"`
	PublicIdentity      *libposta.PublicIdentity   `json:"public_identity,omitempty"`
	Rotation            *keyring.RotationStatement `json:"rotation,omitempty"`
	Method              string                     `json:"method,omitempty"`
	Reason              string                     `json:"reason,omitempty"`

	// pin and update. Omitted fields keep their saved value.
	DisplayName       *string  `json:"display_name,omitempty"`
	Approved          *bool    `json:"approved,omitempty"`
	AllowedRoutes     []string `json:"allowed_routes,omitempty"`
	SSHHostAlias      *string  `json:"ssh_host_alias,omitempty"`
	DropHostAlias     *string  `json:"drop_host_alias,omitempty"`
	ReplyMailboxAlias *string  `json:"reply_mailbox_alias,omitempty"`
	ComlinkIdentity   *string  `json:"comlink_identity,omitempty"`
	ComlinkPeerID     *string  `json:"comlink_peer_id,omitempty"`
	NexumPrincipal    *string  `json:"nexum_principal,omitempty"`
}

func (b postaContactBody) apply(rec *posta.ContactRecord) {
	set := func(dst, src *string) {
		if src != nil {
			*dst = *src
		}
	}
	set(&rec.DisplayName, b.DisplayName)
	set(&rec.SSHHostAlias, b.SSHHostAlias)
	set(&rec.DropHostAlias, b.DropHostAlias)
	set(&rec.ReplyMailboxAlias, b.ReplyMailboxAlias)
	set(&rec.ComlinkIdentity, b.ComlinkIdentity)
	set(&rec.ComlinkPeerID, b.ComlinkPeerID)
	set(&rec.NexumPrincipal, b.NexumPrincipal)
	if b.AllowedRoutes != nil {
		rec.AllowedRoutes = b.AllowedRoutes
	}
	if b.Approved != nil {
		rec.Approved = *b.Approved
		rec.Status = posta.ContactStatusDisabled
		if rec.Approved {
			rec.Status = posta.ContactStatusApproved
		}
	}
}

func (s *Server) handlePostaContactChange(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	var b postaContactBody
	if !decodePostaBody(w, r, &b) {
		return
	}
	ctx := r.Context()
	rec, err := svc.GetContact(ctx, b.ContactID)
	if err != nil && (b.Action != "pin" || !errors.Is(err, posta.ErrNotFound)) {
		s.writePostaFailure(w, r, err)
		return
	}
	conf := keyring.OperatorConfirmation{
		Confirmed: true, OperatorID: postaOperatorID, ConfirmedAt: time.Now().UTC(), ExpectedContactID: b.ContactID,
	}
	switch b.Action {
	case "pin":
		if b.PublicIdentity == nil {
			writeErr(w, http.StatusBadRequest, "public_identity is required")
			return
		}
		if err := b.PublicIdentity.Validate(); err != nil {
			s.writePostaFailure(w, r, err)
			return
		}
		rec.ContactID = b.ContactID
		b.apply(&rec)
		if b.DryRun {
			writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "fingerprint": b.PublicIdentity.Fingerprint, "contact": rec})
			return
		}
		// Pinning trusts the key, so the operator must supply the fingerprint
		// they checked. The one inside the file proves nothing by itself.
		if b.ExpectedFingerprint != b.PublicIdentity.Fingerprint || strings.TrimSpace(b.Method) == "" {
			writePostaErr(w, http.StatusConflict, "fingerprint_mismatch", "supply the fingerprint you checked with the contact and how you checked it")
			return
		}
		conf.ExpectedNewFP = b.ExpectedFingerprint
		// A contact whose key was revoked gets a new generation, not a first pin.
		if trust, tErr := svc.InspectContactTrust(ctx, b.ContactID); tErr == nil && trust.RequiresRePin {
			conf.ExpectedGeneration = uint64(len(trust.KeyringStatus.Generations))
			if _, err = svc.RepinContactOutOfBand(ctx, keyring.RepinRequest{NewPublic: *b.PublicIdentity, OutOfBandMethod: b.Method, Confirmation: conf}); err == nil {
				rec, err = svc.GetContact(ctx, b.ContactID)
			}
			break
		}
		rec, err = svc.PinContactOutOfBand(ctx, rec, *b.PublicIdentity, conf, b.Method)
	case "rotate":
		// The contact signed this change with their current key. The operator
		// still confirms the new fingerprint.
		if b.Rotation == nil || b.Rotation.ContactID != b.ContactID {
			writeErr(w, http.StatusBadRequest, "a rotation statement from this contact is required")
			return
		}
		if b.DryRun {
			writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "contact": rec, "fingerprint": b.Rotation.NewFingerprint})
			return
		}
		if b.ExpectedFingerprint == "" || b.ExpectedFingerprint != b.Rotation.NewFingerprint {
			writePostaErr(w, http.StatusConflict, "fingerprint_mismatch", "the fingerprint does not match the new key in the statement")
			return
		}
		conf.ExpectedOldFP, conf.ExpectedNewFP, conf.ExpectedGeneration = rec.PostaFingerprint, b.ExpectedFingerprint, b.Rotation.NewGeneration
		if _, err = svc.RotateContactKey(ctx, b.Rotation, conf); err == nil {
			rec, err = svc.GetContact(ctx, b.ContactID)
		}
	case "update":
		if b.Approved != nil && (rec.Status == posta.ContactStatusRevoked || rec.Status == posta.ContactStatusNeedsRepin) {
			writePostaErr(w, http.StatusConflict, "contact_revoked", "this contact's key was revoked; check a new key with them and pin it")
			return
		}
		b.apply(&rec)
		if b.DryRun {
			writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "contact": rec})
			return
		}
		rec, err = svc.UpsertContact(ctx, rec)
	case "refresh", "revoke":
		if b.DryRun {
			writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "contact": rec})
			return
		}
		if b.ExpectedFingerprint == "" || b.ExpectedFingerprint != rec.PostaFingerprint {
			writePostaErr(w, http.StatusConflict, "fingerprint_mismatch", "the fingerprint does not match the saved key")
			return
		}
		if b.Action == "refresh" {
			fresh, rErr := svc.RefreshContactTrust(ctx, b.ContactID, keyring.TrustRefresh{Source: firstNonEmpty(b.Method, "operator")})
			if rErr != nil {
				s.writePostaFailure(w, r, rErr)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"contact": rec, "freshness": fresh})
			return
		}
		conf.ExpectedOldFP = b.ExpectedFingerprint
		effect, rErr := svc.RevokeContact(ctx, b.ContactID, firstNonEmpty(b.Reason, "operator request"), conf)
		if rErr != nil {
			s.writePostaFailure(w, r, rErr)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"revoked": effect})
		return
	default:
		writeErr(w, http.StatusBadRequest, "action must be pin, rotate, update, refresh, or revoke")
		return
	}
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"contact": rec})
}

type postaInviteBody struct {
	ContactID  string              `json:"contact_id"`
	RouteID    string              `json:"route_id,omitempty"`
	TTLSeconds int64               `json:"ttl_seconds,omitempty"`
	ExpiresAt  time.Time           `json:"expires_at,omitzero"`
	RequestID  string              `json:"request_id"`
	DryRun     bool                `json:"dry_run"`
	Invitation libposta.Invitation `json:"invitation"`

	// Optional values from a preview. A mismatch means the operator approved
	// something else, so nothing is queued.
	ExpectedFingerprint string `json:"expected_fingerprint,omitempty"`
	ExpectedDigest      string `json:"expected_content_sha256,omitempty"`
}

// postaPreview is what the operator approves before an invitation is sealed.
type postaPreview struct {
	ContactID     string    `json:"contact_id"`
	ContactName   string    `json:"contact_name,omitempty"`
	KeyGeneration uint64    `json:"key_generation"`
	Fingerprint   string    `json:"fingerprint"`
	RouteID       string    `json:"route_id"`
	Deadline      time.Time `json:"deadline"`
	// ContentSHA256 covers the message before sealing. The envelope digest does
	// not exist until then.
	ContentSHA256 string `json:"content_sha256"`
	Blocked       string `json:"blocked,omitempty"`
}

func previewPostaInvite(ctx context.Context, svc *posta.Service, b postaInviteBody) (postaPreview, error) {
	inv := b.Invitation
	inv.InvitationID = ""
	raw, err := json.Marshal(inv)
	if err != nil {
		return postaPreview{}, err
	}
	sum := sha256.Sum256(raw)
	trust, err := svc.InspectContactTrust(ctx, b.ContactID)
	if err != nil {
		return postaPreview{}, err
	}
	st, err := svc.Status(ctx)
	if err != nil {
		return postaPreview{}, err
	}
	now := time.Now().UTC()
	p := postaPreview{
		ContactID: b.ContactID, ContactName: trust.Contact.DisplayName, RouteID: b.RouteID, Deadline: b.ExpiresAt.UTC(),
		KeyGeneration: trust.KeyringStatus.ActiveGeneration, Fingerprint: trust.KeyringStatus.ActiveFingerprint,
		ContentSHA256: "sha256:" + hex.EncodeToString(sum[:]),
	}
	if p.RouteID == "" {
		p.RouteID = posta.RouteOfflineFile
		if len(trust.Contact.AllowedRoutes) > 0 {
			p.RouteID = trust.Contact.AllowedRoutes[0]
		}
	}
	if b.ExpiresAt.IsZero() {
		ttl := policy.DefaultTTL
		if b.TTLSeconds > 0 {
			ttl = time.Duration(min(b.TTLSeconds, int64(policy.MaxTTL/time.Second)+1)) * time.Second
		}
		p.Deadline = now.Add(ttl).Truncate(time.Second)
	}
	check := b.Invitation
	check.InvitationID = "inv-preview"
	if err := check.Validate(); err != nil {
		return p, err
	}
	if check.Constraints["profile"] != "" {
		if err := libposta.ValidateProfile(check); err != nil {
			return p, err
		}
	}
	if eff, err := libposta.EffectiveExpiry(p.Deadline, check); err != nil {
		return p, err
	} else if eff.Before(p.Deadline) {
		p.Deadline = eff
	}
	c := trust.Contact
	switch {
	case st.ReviewOnlyMode:
		p.Blocked = "review_only"
	case st.KeyLocked:
		p.Blocked = "key_locked"
	case !c.Approved || c.Status != posta.ContactStatusApproved:
		p.Blocked = "contact_not_approved"
	case trust.RequiresRePin || !trust.KeyringStatus.HasActive:
		p.Blocked = "trust_blocked"
	case trust.NeedsTrustRefresh:
		p.Blocked = "trust_refresh_needed"
	case len(c.AllowedRoutes) > 0 && !slices.Contains(c.AllowedRoutes, p.RouteID):
		p.Blocked = "route_not_allowed"
	case !p.Deadline.After(now):
		p.Blocked = "expired"
	case p.Deadline.Sub(now) > policy.MaxTTL:
		p.Blocked = "deadline_too_far"
	}
	return p, nil
}

// handlePostaInvite previews or queues one invitation. Queueing seals it but
// contacts nobody; a later sync sends it.
func (s *Server) handlePostaInvite(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	var b postaInviteBody
	if !decodePostaBody(w, r, &b) {
		return
	}
	if b.Invitation.Schema == "" {
		b.Invitation.Schema = libposta.InvitationSchema
	}
	p, err := previewPostaInvite(r.Context(), svc, b)
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	if b.DryRun {
		writeJSON(w, http.StatusOK, map[string]any{"dry_run": true, "preview": p})
		return
	}
	if strings.TrimSpace(b.RequestID) == "" {
		writeErr(w, http.StatusBadRequest, "request_id is required")
		return
	}
	if (b.ExpectedFingerprint != "" && b.ExpectedFingerprint != p.Fingerprint) || (b.ExpectedDigest != "" && b.ExpectedDigest != p.ContentSHA256) {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "the invitation or the contact's key changed since the preview", "code": "preview_changed", "preview": p})
		return
	}
	item, err := svc.EnqueueOutbox(r.Context(), posta.EnqueueRequest{
		ContactID: b.ContactID, RouteID: b.RouteID, Invitation: b.Invitation, RequestID: b.RequestID,
		TTL: time.Duration(b.TTLSeconds) * time.Second, ExpiresAt: b.ExpiresAt,
	})
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queued": item, "content_sha256": p.ContentSHA256, "sent": false})
}

func (s *Server) handlePostaOutbox(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	q := r.URL.Query()
	items, err := svc.ListOutbox(r.Context(), posta.ListOutboxFilter{
		ContactID: queryFirst(q, "contact"), IncludeTerminal: queryBool(q, "include_finished"), Limit: defaultPostaListSize,
	})
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"outbox": nonNilSlice(items), "count": len(items)})
}

type postaOutboxBody struct {
	ExpectedRevision *int64 `json:"expected_revision,omitempty"`
	Path             string `json:"path,omitempty"`
}

func (s *Server) handlePostaOutboxAction(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	var b postaOutboxBody
	if !decodePostaBody(w, r, &b) {
		return
	}
	var item posta.OutboxItem
	var err error
	switch id := r.PathValue("id"); r.PathValue("action") {
	case "cancel":
		if b.ExpectedRevision == nil {
			writeErr(w, http.StatusBadRequest, "expected_revision is required")
			return
		}
		item, err = svc.CancelOutbox(r.Context(), id, *b.ExpectedRevision)
	case "export":
		if !filepath.IsAbs(b.Path) {
			writeErr(w, http.StatusBadRequest, "path must be absolute")
			return
		}
		item, err = svc.ExportOutboxFile(r.Context(), id, b.Path)
	default:
		writeErr(w, http.StatusNotFound, "unknown outbox action")
		return
	}
	if err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"item": item})
}

// handlePostaReceive and handlePostaExchange answer the restricted SSH helper,
// which forwards one bounded request from standard input. Admission decides
// everything; the response repeats no error detail to the remote side.
func (s *Server) handlePostaReceive(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	s.servePostaHelper(w, r, func(out io.Writer) error { return svc.ServeReceive(r.Context(), r.Body, out) })
}

func (s *Server) handlePostaExchange(w http.ResponseWriter, r *http.Request, svc *posta.Service) {
	// The peer comes from the operator's forced command, never from the request
	// the remote side sent.
	peer := queryFirst(r.URL.Query(), "peer")
	if peer == "" {
		writeErr(w, http.StatusBadRequest, "peer is required")
		return
	}
	s.servePostaHelper(w, r, func(out io.Writer) error { return svc.ServeOutboxExchange(r.Context(), peer, r.Body, out) })
}

func (s *Server) servePostaHelper(w http.ResponseWriter, r *http.Request, serve func(io.Writer) error) {
	var out bytes.Buffer
	if err := serve(&out); err != nil {
		s.writePostaFailure(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(out.Bytes())
}

// mcpView answers nex_inbox view=invitations. The settings file is read each
// time, so removing a delegation takes effect at once.
func (p *postaInbox) mcpView(ctx context.Context, callerConvID string) (mcp.PostaInboxView, error) {
	cfg, err := postaconfig.Load(p.dataDir)
	if err != nil || p.Service == nil {
		return mcp.PostaInboxView{}, mcp.ErrPostaInboxNotDelegated
	}
	d, ok := cfg.Delegated(callerConvID, time.Now())
	if !ok {
		return mcp.PostaInboxView{}, mcp.ErrPostaInboxNotDelegated
	}
	view := mcp.PostaInboxView{Scope: d.Scope, Counts: map[string]int{}}
	for _, contact := range slices.Compact(slices.Sorted(slices.Values(d.Contacts))) {
		items, err := p.Service.ListInbox(ctx, posta.ListInboxFilter{SenderID: contact})
		if err != nil {
			return mcp.PostaInboxView{}, errors.New("invitation summary is unavailable")
		}
		for _, it := range items {
			view.Counts[it.State]++
			view.Pending++
			if d.Scope == postaconfig.ScopeMetadata {
				view.Items = append(view.Items, mcp.PostaInboxSummary{
					EnvelopeID: it.EnvelopeID, State: it.State, Profile: it.Profile, ExpiresAt: it.EffectiveExpiresAt,
				})
			}
		}
	}
	return view, nil
}
