package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
)

// Register enrolls/reuses the local handset profile with opt-in multi-call capacity (1..128).
func (c *Client) Register(ctx context.Context, maxCalls int) (string, int, error) {
	return c.RegisterWithProfile(ctx, maxCalls, nil)
}

// RegisterWithProfile enrolls/reuses the local handset profile with opt-in multi-call
// capacity (1..128) and an optional public introduction.Profile (name <=64, bio <=280 runes).
func (c *Client) RegisterWithProfile(ctx context.Context, maxCalls int, profile *IntroductionProfile) (string, int, error) {
	if maxCalls > MaxAllowedCalls {
		maxCalls = MaxAllowedCalls
	}
	args := map[string]any{}
	if maxCalls > 1 {
		args["max_calls"] = maxCalls
	}
	if profile != nil {
		if !profile.Valid() {
			return "", 0, errors.New("comlinkbridge: invalid introduction profile")
		}
		args["name"] = profile.Name
		args["bio"] = profile.Bio
	}
	raw, err := c.CallTool(ctx, "register", args)
	if err != nil {
		return "", 0, ParseHandsetError(raw, err)
	}
	var out struct {
		Number   string `json:"number"`
		MaxCalls int    `json:"max_calls"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || !numberBase36Regex.MatchString(out.Number) {
		return "", 0, errors.New("comlinkbridge: invalid number from register")
	}
	if out.MaxCalls <= 0 {
		if maxCalls >= 1 && maxCalls <= MaxAllowedCalls {
			out.MaxCalls = maxCalls
		} else {
			out.MaxCalls = 1
		}
	}
	c.selfNumber.Store(out.Number)
	return out.Number, out.MaxCalls, nil
}

// SelfNumber returns the registered 128-char Comlink number of this handset, if registered.
func (c *Client) SelfNumber() string {
	if c == nil {
		return ""
	}
	if v, ok := c.selfNumber.Load().(string); ok {
		return v
	}
	return ""
}

// Contact represents one saved handset address-book contact.
type Contact struct {
	Name                  string `json:"name"`
	Number                string `json:"number"`
	CommunicationApproved bool   `json:"communication_approved"`
}

func (c *Client) ContactsList(ctx context.Context) ([]Contact, error) {
	raw, err := c.CallTool(ctx, "contacts_list", nil)
	if err != nil {
		return nil, err
	}
	var wrap struct {
		Contacts []Contact `json:"contacts"`
	}
	if json.Unmarshal(raw, &wrap) == nil && len(wrap.Contacts) > 0 {
		return wrap.Contacts, nil
	}
	var direct []Contact
	if err := json.Unmarshal(raw, &direct); err != nil {
		return nil, err
	}
	return direct, nil
}

// Whois performs a live presence check via the handset whois RPC without serving
// stale cache hits (critical for dial/redial transitions right after hangup), while
// refreshing the WhoisProfile SWR cache on verified success.
func (c *Client) Whois(ctx context.Context, number string) (bool, error) {
	if c == nil {
		return false, errors.New("comlinkbridge: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	res, err := c.fetchWhoisProfile(ctx, number)
	if err != nil {
		return false, err
	}
	if key := strings.TrimSpace(number); key != "" {
		c.storeWhoisCacheEntry(key, res)
	}
	return res.Online, nil
}

// UpdateProfile updates this handset's signed public introduction.Profile via update_profile.
func (c *Client) UpdateProfile(ctx context.Context, profile IntroductionProfile) (IntroductionProfile, error) {
	if !profile.Valid() {
		return IntroductionProfile{}, errors.New("comlinkbridge: invalid introduction profile")
	}
	raw, err := c.CallTool(ctx, "update_profile", map[string]any{
		"name": profile.Name,
		"bio":  profile.Bio,
	})
	if err != nil {
		return IntroductionProfile{}, err
	}
	var out struct {
		Updated      bool                 `json:"updated"`
		Introduction *IntroductionProfile `json:"introduction,omitempty"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return IntroductionProfile{}, fmt.Errorf("comlinkbridge: decode update_profile: %w", err)
	}
	if out.Introduction != nil {
		if !out.Introduction.Valid() {
			return IntroductionProfile{}, errors.New("comlinkbridge: handset returned invalid introduction profile")
		}
		c.invalidateWhoisCache(c.SelfNumber())
		return *out.Introduction, nil
	}
	c.invalidateWhoisCache(c.SelfNumber())
	return profile, nil
}

func cloneWhoisResult(r WhoisResult) WhoisResult {
	out := r
	if r.Credential != nil {
		cp := *r.Credential
		if len(cp.Owner.Signing) > 0 {
			cp.Owner.Signing = append([]byte(nil), cp.Owner.Signing...)
		}
		if len(cp.Mother) > 0 {
			cp.Mother = append([]byte(nil), cp.Mother...)
		}
		if len(cp.Signature) > 0 {
			cp.Signature = append([]byte(nil), cp.Signature...)
		}
		out.Credential = &cp
	}
	if r.Introduction != nil {
		cp := *r.Introduction
		out.Introduction = &cp
	}
	if r.SignedIntroduction != nil {
		cp := *r.SignedIntroduction
		if len(cp.Signature) > 0 {
			cp.Signature = append([]byte(nil), cp.Signature...)
		}
		out.SignedIntroduction = &cp
	}
	return out
}

func (c *Client) whoisClock() time.Time {
	if c != nil && c.whoisNow != nil {
		return c.whoisNow()
	}
	return time.Now()
}

func (c *Client) invalidateWhoisCache(number string) {
	number = strings.TrimSpace(number)
	if c == nil || number == "" {
		return
	}
	c.whoisMu.Lock()
	delete(c.whoisCache, number)
	c.whoisMu.Unlock()
}

// WhoisProfile queries live peer presence, public credential, and signed introduction.Profile.
// Verified successful responses are served via a bounded per-Client SWR cache (60s fresh / 5m stale
// for online peers; 2s fresh / 10s stale for offline peers) with singleflight deduplication.
// Errors and signature verification failures are never cached (fail-closed).
func (c *Client) WhoisProfile(ctx context.Context, number string) (WhoisResult, error) {
	if c == nil {
		return WhoisResult{}, errors.New("comlinkbridge: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := strings.TrimSpace(number)
	if key == "" {
		return c.fetchWhoisProfile(ctx, number)
	}
	now := c.whoisClock()

	c.whoisMu.Lock()
	if entry, ok := c.whoisCache[key]; ok {
		freshTTL := whoisCacheFreshTTL
		staleTTL := whoisCacheStaleTTL
		if !entry.result.Online {
			freshTTL = whoisOfflineCacheFreshTTL
			staleTTL = whoisOfflineCacheStaleTTL
		}
		age := now.Sub(entry.fetchedAt)
		if age >= 0 && age < freshTTL {
			res := cloneWhoisResult(entry.result)
			c.whoisMu.Unlock()
			return res, nil
		}
		if age >= 0 && age < staleTTL {
			res := cloneWhoisResult(entry.result)
			if !c.closed.Load() && c.ctx != nil && c.whoisInFlight[key] == nil {
				fl := &whoisInFlight{done: make(chan struct{})}
				if c.whoisInFlight == nil {
					c.whoisInFlight = make(map[string]*whoisInFlight)
				}
				c.whoisInFlight[key] = fl
				go func() {
					bgCtx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
					defer cancel()
					c.completeWhoisFlight(bgCtx, key, number, fl)
				}()
			}
			c.whoisMu.Unlock()
			return res, nil
		}
	}

	if fl, ok := c.whoisInFlight[key]; ok {
		c.whoisMu.Unlock()
		select {
		case <-fl.done:
			if fl.err != nil {
				return WhoisResult{}, fl.err
			}
			return cloneWhoisResult(fl.res), nil
		case <-ctx.Done():
			return WhoisResult{}, ctx.Err()
		}
	}

	fl := &whoisInFlight{done: make(chan struct{})}
	if c.whoisInFlight == nil {
		c.whoisInFlight = make(map[string]*whoisInFlight)
	}
	c.whoisInFlight[key] = fl
	c.whoisMu.Unlock()

	// Run the RPC on a goroutine detached from a single caller's cancellation when
	// Client has a lifecycle context so a second coalesced caller isn't needlessly
	// aborted if the first caller cancels early; fall back to ctx directly otherwise.
	fetchCtx := ctx
	var fetchCancel context.CancelFunc
	if c.ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			fetchCtx, fetchCancel = context.WithDeadline(c.ctx, deadline)
		} else {
			fetchCtx, fetchCancel = context.WithTimeout(c.ctx, 15*time.Second)
		}
		go func() {
			defer fetchCancel()
			c.completeWhoisFlight(fetchCtx, key, number, fl)
		}()
		select {
		case <-fl.done:
			if fl.err != nil {
				return WhoisResult{}, fl.err
			}
			return cloneWhoisResult(fl.res), nil
		case <-ctx.Done():
			return WhoisResult{}, ctx.Err()
		}
	}
	c.completeWhoisFlight(fetchCtx, key, number, fl)
	if fl.err != nil {
		return WhoisResult{}, fl.err
	}
	return cloneWhoisResult(fl.res), nil
}

func (c *Client) storeWhoisCacheEntry(key string, res WhoisResult) {
	c.whoisMu.Lock()
	if c.whoisCache == nil {
		c.whoisCache = make(map[string]whoisCacheEntry)
	}
	if len(c.whoisCache) >= whoisCacheMaxEntries {
		if _, exists := c.whoisCache[key]; !exists {
			c.evictOldestWhoisLocked()
		}
	}
	c.whoisCache[key] = whoisCacheEntry{
		result:    cloneWhoisResult(res),
		fetchedAt: c.whoisClock(),
	}
	c.whoisMu.Unlock()
}

func (c *Client) completeWhoisFlight(ctx context.Context, key, number string, fl *whoisInFlight) {
	res, err := c.fetchWhoisProfile(ctx, number)
	fl.res = res
	fl.err = err
	c.whoisMu.Lock()
	if err == nil {
		if c.whoisCache == nil {
			c.whoisCache = make(map[string]whoisCacheEntry)
		}
		if len(c.whoisCache) >= whoisCacheMaxEntries {
			if _, exists := c.whoisCache[key]; !exists {
				c.evictOldestWhoisLocked()
			}
		}
		c.whoisCache[key] = whoisCacheEntry{
			result:    cloneWhoisResult(res),
			fetchedAt: c.whoisClock(),
		}
	}
	if c.whoisInFlight[key] == fl {
		delete(c.whoisInFlight, key)
	}
	c.whoisMu.Unlock()
	close(fl.done)
}

func (c *Client) evictOldestWhoisLocked() {
	var oldestKey string
	var oldestTime time.Time
	first := true
	for k, v := range c.whoisCache {
		if first || v.fetchedAt.Before(oldestTime) {
			oldestKey = k
			oldestTime = v.fetchedAt
			first = false
		}
	}
	if !first {
		delete(c.whoisCache, oldestKey)
	}
}

func (c *Client) fetchWhoisProfile(ctx context.Context, number string) (WhoisResult, error) {
	raw, err := c.CallTool(ctx, "whois", map[string]any{"number": number})
	if err != nil {
		return WhoisResult{}, err
	}
	return ParseWhoisResult(number, raw)
}

func (c *Client) parsePacketOutcome(raw json.RawMessage, callErr error, expectCall string) (DeliveryEnvelope, error) {
	parsed, ok := ParseDeliveryEnvelope(raw)
	if callErr != nil {
		if ok {
			if parsed.Call == "" {
				parsed.Call = expectCall
			}
			if parsed.Reason == "" {
				parsed.Reason = boundDeliveryReason(callErr.Error())
			}
			if parsed.Outcome == OutcomeSwitchAccepted {
				parsed.Outcome = OutcomeUnknown
			}
			return parsed, &DeliveryError{Envelope: parsed, Err: callErr}
		}
		outcome := OutcomeRefused
		if errors.Is(callErr, context.Canceled) || errors.Is(callErr, context.DeadlineExceeded) || strings.Contains(strings.ToLower(callErr.Error()), "session closed") || strings.Contains(strings.ToLower(callErr.Error()), "disconnected") {
			outcome = OutcomeUnknown
		}
		env := DeliveryEnvelope{Outcome: outcome, Call: expectCall, Reason: boundDeliveryReason(callErr.Error())}
		return env, &DeliveryError{Envelope: env, Err: callErr}
	}
	if ok {
		if parsed.Call == "" {
			parsed.Call = expectCall
		}
		if parsed.Outcome != OutcomeSwitchAccepted {
			err := fmt.Errorf("comlinkbridge: delivery %s (%s)", parsed.Outcome, parsed.Reason)
			return parsed, &DeliveryError{Envelope: parsed, Err: err}
		}
		return parsed, nil
	}
	if c.SupportsOutcomes() {
		err := errors.New("comlinkbridge: packet tool response missing comlink.fyi/outcomes v1 envelope")
		env := DeliveryEnvelope{Outcome: OutcomeUnknown, Call: expectCall, Reason: boundDeliveryReason(err.Error())}
		return env, &DeliveryError{Envelope: env, Err: err}
	}
	// Legacy non-outcomes handset compatibility: extract optional call ID from legacy response.
	callID := expectCall
	if callID == "" && len(raw) > 0 {
		var legacy struct {
			Call string `json:"call"`
		}
		if json.Unmarshal(raw, &legacy) == nil && legacy.Call != "" {
			callID = legacy.Call
		}
	}
	return DeliveryEnvelope{Outcome: OutcomeSwitchAccepted, Call: callID}, nil
}

// DialWithOutcome dials peer to and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) DialWithOutcome(ctx context.Context, to string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "dial", map[string]any{"to": to})
	env, parseErr := c.parsePacketOutcome(raw, err, "")
	if parseErr != nil {
		return env, parseErr
	}
	if !callHex64Pattern.MatchString(env.Call) {
		invalidErr := errors.New("comlinkbridge: invalid call id from dial")
		env.Outcome = OutcomeUnknown
		env.Reason = boundDeliveryReason(invalidErr.Error())
		return env, &DeliveryError{Envelope: env, Err: invalidErr}
	}
	return env, nil
}

func (c *Client) Dial(ctx context.Context, to string) (string, error) {
	env, err := c.DialWithOutcome(ctx, to)
	if err != nil {
		return "", err
	}
	return env.Call, nil
}

// AnswerWithOutcome answers call and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) AnswerWithOutcome(ctx context.Context, call string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "answer", map[string]any{"call": call})
	return c.parsePacketOutcome(raw, err, call)
}

func (c *Client) Answer(ctx context.Context, call string) error {
	_, err := c.AnswerWithOutcome(ctx, call)
	return err
}

// RejectWithOutcome rejects call and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) RejectWithOutcome(ctx context.Context, call string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "reject", map[string]any{"call": call})
	return c.parsePacketOutcome(raw, err, call)
}

func (c *Client) Reject(ctx context.Context, call string) error {
	_, err := c.RejectWithOutcome(ctx, call)
	return err
}

// HangupWithOutcome hangs up call and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) HangupWithOutcome(ctx context.Context, call string) (DeliveryEnvelope, error) {
	raw, err := c.CallTool(ctx, "hangup", map[string]any{"call": call})
	return c.parsePacketOutcome(raw, err, call)
}

func (c *Client) Hangup(ctx context.Context, call string) error {
	_, err := c.HangupWithOutcome(ctx, call)
	return err
}

// SayWithOutcome sends human-readable text and returns the classified comlink.fyi/outcomes v1 DeliveryEnvelope.
func (c *Client) SayWithOutcome(ctx context.Context, call, text string) (DeliveryEnvelope, error) {
	if len(text) > 60000 {
		text = text[:60000] + "\n...[truncated]"
	}
	raw, err := c.CallTool(ctx, "say", map[string]any{"call": call, "text": text})
	return c.parsePacketOutcome(raw, err, call)
}

// Say sends human-readable text (used by EscalationBridge), truncating cleanly
// above 60,000 B for mobile readability. Protocol JSON frames MUST use SayFrame.
func (c *Client) Say(ctx context.Context, call, text string) error {
	_, err := c.SayWithOutcome(ctx, call, text)
	return err
}

// SayFrameWithOutcome sends a protocol JSON frame without truncation and returns its DeliveryEnvelope.
func (c *Client) SayFrameWithOutcome(ctx context.Context, call, text string) (DeliveryEnvelope, error) {
	if len(text) > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		err := fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, len(text), MaxEventTextBytes)
		env := DeliveryEnvelope{Outcome: OutcomeNotSubmitted, Call: call, Reason: boundDeliveryReason(err.Error())}
		return env, &DeliveryError{Envelope: env, Err: err}
	}
	raw, err := c.CallTool(ctx, "say", map[string]any{"call": call, "text": text})
	env, parseErr := c.parsePacketOutcome(raw, err, call)
	if parseErr == nil {
		op, ok := extractNectereOp(text)
		if !ok {
			op = "other"
		}
		telemetry.Default().Comlink.ObserveFrame(op, int64(len(text)))
	}
	return env, parseErr
}

// SayFrame sends a protocol JSON frame over call without silent truncation.
// Fails closed with ErrFrameTooLarge whenever len(text) > MaxEventTextBytes (65536).
func (c *Client) SayFrame(ctx context.Context, call, text string) error {
	_, err := c.SayFrameWithOutcome(ctx, call, text)
	return err
}

func (c *Client) AgreementOpen(ctx context.Context, args map[string]any) (json.RawMessage, error) {
	return c.CallTool(ctx, "agreement_open", args)
}

func (c *Client) AgreementApply(ctx context.Context, args map[string]any) (json.RawMessage, error) {
	return c.CallTool(ctx, "agreement_apply", args)
}

func (c *Client) AgreementView(ctx context.Context, protocolID string) (json.RawMessage, error) {
	return c.CallTool(ctx, "agreement_view", map[string]any{"protocol_id": protocolID})
}

func (c *Client) AgreementReconcile(ctx context.Context, call, request string) (json.RawMessage, error) {
	args := map[string]any{}
	if call != "" {
		args["call"] = call
	}
	if request != "" {
		args["request"] = request
	}
	return c.CallTool(ctx, "agreement_reconcile", args)
}

func (c *Client) AgreementBroadcast(ctx context.Context, calls []string, accordID string, maxConcurrency int) (json.RawMessage, error) {
	args := map[string]any{"calls": calls}
	if accordID != "" {
		args["accord_id"] = accordID
	}
	if maxConcurrency > 0 {
		args["max_concurrency"] = maxConcurrency
	}
	return c.CallTool(ctx, "agreement_broadcast", args)
}

func (c *Client) AccordOpen(ctx context.Context, call string, spec any) (json.RawMessage, error) {
	return c.CallTool(ctx, "accord_open", map[string]any{"call": call, "spec": spec})
}

func (c *Client) AccordApply(ctx context.Context, args map[string]any) (json.RawMessage, error) {
	return c.CallTool(ctx, "accord_apply", args)
}

func (c *Client) AccordView(ctx context.Context, accordID string) (json.RawMessage, error) {
	return c.CallTool(ctx, "accord_view", map[string]any{"accord_id": accordID})
}

func (c *Client) HandoffSend(ctx context.Context, call string, handoff any, expectedTaskID, expectedResultHash string) (json.RawMessage, error) {
	return c.CallTool(ctx, "handoff_send", map[string]any{
		"call":                 call,
		"handoff":              handoff,
		"expected_task_id":     expectedTaskID,
		"expected_result_hash": expectedResultHash,
	})
}

// ResolvePeerNumber resolves an exact 128-char Comlink number directly or looks up
// a saved contact name (requiring communication_approved == true) via contacts_list.
func (c *Client) ResolvePeerNumber(ctx context.Context, peer string) (string, error) {
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return "", errors.New("comlinkbridge: empty peer")
	}
	if numberBase36Regex.MatchString(peer) {
		return peer, nil
	}
	contacts, err := c.ContactsList(ctx)
	if err != nil {
		return "", fmt.Errorf("resolve contact %q: %w", peer, err)
	}
	for _, ct := range contacts {
		if strings.EqualFold(strings.TrimSpace(ct.Name), peer) {
			if !ct.CommunicationApproved {
				return "", fmt.Errorf("contact %q is not communication_approved", peer)
			}
			if !numberBase36Regex.MatchString(ct.Number) {
				return "", fmt.Errorf("contact %q has invalid Comlink number", peer)
			}
			return ct.Number, nil
		}
	}
	return "", fmt.Errorf("contact %q not found in handset address book", peer)
}
