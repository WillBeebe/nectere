package posta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/portus"
	libposta "github.com/WillBeebe/posta"

	"github.com/WillBeebe/nectere/v2/internal/portusfetch"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

const (
	pullsDirName        = "pulls"
	exchangeSchema      = "nectere/posta-exchange/v1"
	maxExchangeRequest  = 128 << 10
	maxExchangeResponse = 128 << 10
	exchangePageSize    = 50
	maxExchangePages    = 20 // Covers the 1,000-item global cap.

	opStage   = "stage"
	opList    = "list"
	opRead    = "read"
	opAck     = "ack"
	opReceipt = "receipt"
)

type exchangeRequest struct {
	Schema     string                       `json:"schema"`
	Op         string                       `json:"op"`
	EnvelopeID string                       `json:"envelope_id,omitempty"`
	After      string                       `json:"after,omitempty"`
	Offset     int64                        `json:"offset,omitempty"`
	Length     int                          `json:"length,omitempty"`
	Envelope   []byte                       `json:"envelope,omitempty"`
	Descriptor *libposta.TransferDescriptor `json:"descriptor,omitempty"`
	Receipt    *libposta.DepositReceipt     `json:"receipt,omitempty"`
}

type exchangeResponse struct {
	Schema      string                         `json:"schema"`
	OK          bool                           `json:"ok"`
	Descriptors []*libposta.TransferDescriptor `json:"descriptors,omitempty"`
	Data        []byte                         `json:"data,omitempty"`
	TotalSize   int64                          `json:"total_size,omitempty"`
	Receipt     *libposta.DepositReceipt       `json:"receipt,omitempty"`
}

// exchangeSource is what one authenticated peer may reach. Every method takes
// the peer that the operator bound to the connection, never one named in the
// request, so a peer can only see mail addressed to it or sent by it.
type exchangeSource interface {
	stage(ctx context.Context, peer string, d *libposta.TransferDescriptor, raw []byte) (*libposta.DepositReceipt, error)
	list(ctx context.Context, peer, after string, limit int) ([]*libposta.TransferDescriptor, error)
	read(ctx context.Context, peer, envelopeID string) ([]byte, error)
	ack(ctx context.Context, peer string, receipt *libposta.DepositReceipt) error
	receipt(ctx context.Context, peer, envelopeID string) (*libposta.DepositReceipt, error)
}

// serveExchange answers one bounded request. Failures are reported only as
// ok=false so a peer cannot probe what exists.
func serveExchange(ctx context.Context, src exchangeSource, peer string, stdin io.Reader, stdout io.Writer) error {
	if err := validateSafeID(peer); err != nil {
		return fmt.Errorf("%w: peer: %v", ErrInvalidConfig, err)
	}
	raw, err := io.ReadAll(io.LimitReader(stdin, maxExchangeRequest+1))
	if err != nil {
		return fmt.Errorf("posta transport: read request: %w", err)
	}
	resp := exchangeResponse{Schema: exchangeSchema}
	var req exchangeRequest
	if len(raw) <= maxExchangeRequest && decodeStrictJSON(raw, &req) == nil && req.Schema == exchangeSchema {
		err = handleExchange(ctx, src, peer, req, &resp)
		resp.OK = err == nil
	}
	if !resp.OK {
		resp = exchangeResponse{Schema: exchangeSchema}
	}
	return json.NewEncoder(stdout).Encode(resp)
}

func handleExchange(ctx context.Context, src exchangeSource, peer string, req exchangeRequest, resp *exchangeResponse) (err error) {
	if req.EnvelopeID != "" {
		if err := validateSafeID(req.EnvelopeID); err != nil {
			return err
		}
	}
	switch req.Op {
	case opStage:
		if req.Descriptor == nil {
			return libposta.ErrInvalidDescriptor
		}
		resp.Receipt, err = src.stage(ctx, peer, req.Descriptor, req.Envelope)
	case opList:
		resp.Descriptors, err = src.list(ctx, peer, req.After, exchangePageSize)
	case opRead:
		var data []byte
		if data, err = src.read(ctx, peer, req.EnvelopeID); err != nil {
			return err
		}
		if req.Offset < 0 || req.Offset > int64(len(data)) || req.Length <= 0 || req.Length > portusfetch.DefaultChunkBytes {
			return errors.New("posta transport: invalid range")
		}
		resp.TotalSize = int64(len(data))
		resp.Data = data[req.Offset:min(req.Offset+int64(req.Length), int64(len(data)))]
	case opAck:
		if req.Receipt == nil {
			return libposta.ErrInvalidReceipt
		}
		err = src.ack(ctx, peer, req.Receipt)
	case opReceipt:
		resp.Receipt, err = src.receipt(ctx, peer, req.EnvelopeID)
	default:
		err = errors.New("posta transport: unknown operation")
	}
	return err
}

func (c *Courier) exchange(ctx context.Context, alias string, req exchangeRequest) (exchangeResponse, error) {
	var resp exchangeResponse
	req.Schema = exchangeSchema
	raw, err := json.Marshal(req)
	if err != nil {
		return resp, err
	}
	out, err := c.remote.Run(ctx, alias, remoteExchange, raw, maxExchangeResponse)
	if err != nil {
		return resp, err
	}
	if err := decodeStrictJSON(out, &resp); err != nil || resp.Schema != exchangeSchema {
		return exchangeResponse{}, errors.New("posta transport: invalid exchange response")
	}
	if !resp.OK {
		return exchangeResponse{}, ErrRefused
	}
	return resp, nil
}

// ServeOutboxExchange lets peer pull mail addressed to it from this outbox by
// range and return its signed receipt. Only items on the Portus route are visible.
func (s *Service) ServeOutboxExchange(ctx context.Context, peer string, stdin io.Reader, stdout io.Writer) error {
	return serveExchange(ctx, outboxSource{s}, peer, stdin, stdout)
}

type outboxSource struct{ svc *Service }

func (o outboxSource) find(ctx context.Context, peer, envelopeID string) (OutboxItem, error) {
	items, err := o.svc.ListOutbox(ctx, ListOutboxFilter{ContactID: peer, IncludeTerminal: true})
	if err != nil {
		return OutboxItem{}, err
	}
	for _, item := range items {
		if item.EnvelopeID == envelopeID && item.RouteID == RoutePortus {
			return item, nil
		}
	}
	return OutboxItem{}, ErrNotFound
}

func (o outboxSource) stage(context.Context, string, *libposta.TransferDescriptor, []byte) (*libposta.DepositReceipt, error) {
	return nil, ErrPolicyDenied
}

func (o outboxSource) receipt(context.Context, string, string) (*libposta.DepositReceipt, error) {
	return nil, ErrPolicyDenied
}

func (o outboxSource) list(ctx context.Context, peer, after string, limit int) ([]*libposta.TransferDescriptor, error) {
	items, err := o.svc.ListOutbox(ctx, ListOutboxFilter{ContactID: peer})
	if err != nil {
		return nil, err
	}
	byID := make(map[string]OutboxItem, len(items))
	ids := make([]string, 0, len(items))
	for _, item := range items {
		if item.RouteID == RoutePortus {
			byID[item.EnvelopeID] = item
			ids = append(ids, item.EnvelopeID)
		}
	}
	var out []*libposta.TransferDescriptor
	for _, id := range pageAfter(ids, after, limit) {
		if _, err := o.svc.sendRoute(ctx, byID[id]); err != nil {
			continue
		}
		d, err := o.svc.CreateTransferDescriptor(ctx, byID[id].OutboxID, time.Time{})
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

func (o outboxSource) read(ctx context.Context, peer, envelopeID string) ([]byte, error) {
	item, err := o.find(ctx, peer, envelopeID)
	if err != nil {
		return nil, err
	}
	if item.State != policy.OutboxQueued && item.State != policy.OutboxTransferring && item.State != policy.OutboxDeliveryUncertain {
		return nil, ErrNotFound // Cancelled, blocked or finished items are not served.
	}
	if _, err := o.svc.sendRoute(ctx, item); err != nil {
		return nil, err
	}
	return o.svc.readVerifiedOutboxBytes(item)
}

func (o outboxSource) ack(ctx context.Context, peer string, receipt *libposta.DepositReceipt) error {
	item, err := o.find(ctx, peer, receipt.EnvelopeID)
	if err != nil {
		return err
	}
	if receipt.Stage != libposta.DepositStageDepositedRecipient {
		return libposta.ErrInvalidReceipt
	}
	_, err = o.svc.recordReceipt(ctx, item.OutboxID, receipt, nil)
	return err
}

// PullEnvelope verifies a sender-signed descriptor against local pins and
// limits, fetches exactly those bytes with a resumable Portus transfer, checks
// them again, and only then runs normal admission.
//
// The staging name is derived from the approved hash, so repeating the call
// with the same descriptor resumes, and different content cannot share progress.
// maxNewBytes limits this attempt (0 means no limit); an incomplete transfer
// returns portus.ErrInterrupted.
func (s *Service) PullEnvelope(ctx context.Context, d *libposta.TransferDescriptor, fetch portusfetch.FetchFunc, maxNewBytes int64) (AdmitResult, error) {
	if err := s.ensureOpen(); err != nil {
		return AdmitResult{}, err
	}
	if err := s.verifyPullDescriptor(ctx, d); err != nil {
		return AdmitResult{}, err
	}
	sum, err := d.FileSHA256Hex()
	if err != nil {
		return AdmitResult{}, err
	}
	// The spool path was already checked for symlinks when the service opened;
	// resolve system aliases above it so portusfetch accepts the parent.
	root, err := filepath.EvalSymlinks(s.spoolDir)
	if err != nil {
		return AdmitResult{}, err
	}
	dir, name := filepath.Join(root, pullsDirName), sum+envelopeFileSuffix
	s.prunePulls(dir)
	if _, err := portusfetch.Receive(ctx, fetch, filepath.Join(dir, name), sum, d.FileSize, 0, portus.Options{MaxBytes: maxNewBytes}); err != nil {
		return AdmitResult{}, err
	}
	raw, err := portusfetch.ReadVerifiedRegularFile(dir, name, sum, d.FileSize)
	if err != nil {
		return AdmitResult{}, err
	}
	// The transfer may have taken a while, so check expiry and trust again.
	if err = s.verifyPullDescriptor(ctx, d); err == nil {
		err = libposta.VerifyTransferDescriptorBytes(d, raw, int(s.pilot.MaxEnvelopeBytes))
	}
	var res AdmitResult
	if err == nil {
		res, err = s.ReceiveSealed(ctx, raw, RoutePortus)
	}
	if err == nil || !(isTransientAdmissionBlock(res.Reason, err) || (res.Reason == "" && ctx.Err() != nil)) {
		_ = os.Remove(filepath.Join(dir, name))
	}
	return res, err
}

func (s *Service) verifyPullDescriptor(ctx context.Context, d *libposta.TransferDescriptor) error {
	if !s.enabled {
		return ErrServiceDisabled
	}
	if err := d.ValidateStructure(); err != nil {
		return err
	}
	contact, err := s.GetContact(ctx, d.SenderID)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: descriptor sender is not a contact", ErrTrustBlocked)
	} else if err != nil {
		return err
	}
	if !contact.Approved || contact.Status != ContactStatusApproved {
		return fmt.Errorf("%w: descriptor sender is not approved", ErrTrustBlocked)
	}
	if !containsString(contact.AllowedRoutes, RoutePortus) && !containsString(contact.AllowedRoutes, RouteDropHost) {
		return fmt.Errorf("%w: pull is not an approved route for this contact", ErrPolicyDenied)
	}
	now := s.now()
	hdr := &libposta.Envelope{
		SenderID: d.SenderID, SenderFingerprint: d.SenderFingerprint,
		RecipientID: d.RecipientID, RecipientFingerprint: d.RecipientFingerprint,
	}
	recipient, _, checkRecipient, recipientTrust, match := s.resolveAdmissionRecipient(hdr, now)
	if !match {
		return fmt.Errorf("%w: %w", libposta.ErrInvalidDescriptor, libposta.ErrWrongRecipient)
	}
	sender, _, pinned, senderTrust, _, err := s.resolveAdmissionSender(hdr, d.EnvelopeDigest, now)
	if err != nil {
		return mapKeyringError(err)
	}
	if !pinned {
		return fmt.Errorf("%w: descriptor sender key is not pinned", ErrTrustBlocked)
	}
	trust := []policy.KeyTrustIn{senderTrust}
	if checkRecipient {
		trust = append(trust, recipientTrust)
	}
	for _, in := range trust {
		out, err := policy.TryEvalKeyTrust(in)
		if err != nil {
			return err
		}
		if !out.Allowed {
			return mapAdmissionDenyError(out.Reason)
		}
	}
	return libposta.VerifyTransferDescriptor(d, recipient, sender, libposta.TransferVerifyOptions{
		Now: now, MaxClockSkew: time.Duration(s.pilot.MaxClockSkewSec) * time.Second, MaxBytes: s.pilot.MaxEnvelopeBytes,
	})
}

// prunePulls removes staging files too old to belong to a live invitation.
func (s *Service) prunePulls(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	cutoff := s.now().Add(-time.Duration(s.pilot.MaxTtlSec) * time.Second)
	for _, e := range entries {
		if info, err := e.Info(); err == nil && info.Mode().IsRegular() && info.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

// PullReport summarizes one pull pass without naming peers.
type PullReport struct {
	Admitted   int `json:"admitted"`
	Duplicates int `json:"duplicates"`
	Acked      int `json:"acked"`
	Failed     int `json:"failed"`
}

// PullFromContact pulls mail that an approved contact holds for this operator.
func (c *Courier) PullFromContact(ctx context.Context, contactID string) (PullReport, error) {
	contact, err := c.svc.GetContact(ctx, contactID)
	if err != nil {
		return PullReport{}, err
	}
	if !contact.Approved || contact.Status != ContactStatusApproved || !containsString(contact.AllowedRoutes, RoutePortus) {
		return PullReport{}, fmt.Errorf("%w: Portus is not an approved route for this contact", ErrPolicyDenied)
	}
	if contact.SSHHostAlias == "" {
		return PullReport{}, fmt.Errorf("%w: no host alias is mapped for this contact", ErrOperatorAction)
	}
	return c.pull(ctx, contact.SSHHostAlias, contactID)
}

// PullFromDropHost pulls and acknowledges mail staged at a pinned drop host.
func (c *Courier) PullFromDropHost(ctx context.Context, alias string) (PullReport, error) {
	if _, ok := c.dropHosts[alias]; !ok {
		return PullReport{}, fmt.Errorf("%w: drop host identity is not pinned", ErrTrustBlocked)
	}
	return c.pull(ctx, alias, "")
}

func (c *Courier) pull(ctx context.Context, alias, onlySender string) (PullReport, error) {
	var rep PullReport
	if !c.svc.enabled {
		return rep, ErrServiceDisabled
	}
	if err := c.remote.Ready(ctx, alias); err != nil {
		return rep, err
	}
	after := ""
	for range maxExchangePages {
		page, err := c.exchange(ctx, alias, exchangeRequest{Op: opList, After: after})
		if err != nil {
			return rep, err
		}
		next := after
		for _, d := range page.Descriptors {
			if err := ctx.Err(); err != nil {
				return rep, err
			}
			if d == nil {
				rep.Failed++
				continue
			}
			next = max(next, d.EnvelopeID)
			// One bad item must not stop the others.
			c.pullOne(ctx, alias, onlySender, d, &rep)
		}
		if len(page.Descriptors) == 0 || next == after {
			return rep, nil
		}
		after = next
	}
	return rep, nil
}

func (c *Courier) pullOne(ctx context.Context, alias, onlySender string, d *libposta.TransferDescriptor, rep *PullReport) {
	if onlySender != "" && d.SenderID != onlySender {
		rep.Failed++
		return
	}
	fetch := func(ctx context.Context, offset int64, length int) ([]byte, bool, int64, error) {
		resp, err := c.exchange(ctx, alias, exchangeRequest{Op: opRead, EnvelopeID: d.EnvelopeID, Offset: offset, Length: length})
		if err != nil {
			return nil, false, 0, err
		}
		return resp.Data, offset+int64(len(resp.Data)) >= resp.TotalSize, resp.TotalSize, nil
	}
	res, err := c.svc.PullEnvelope(ctx, d, fetch, 0)
	if err != nil {
		rep.Failed++
		return
	}
	if res.IdempotentDuplicate {
		rep.Duplicates++
	} else {
		rep.Admitted++
	}
	// Without a signed receipt (key locked) the source keeps the mail, and the
	// next pull can acknowledge it.
	if res.Receipt == nil {
		return
	}
	if _, err := c.exchange(ctx, alias, exchangeRequest{Op: opAck, Receipt: res.Receipt}); err == nil {
		rep.Acked++
	}
}

// pageAfter sorts ids and returns up to limit entries strictly after the cursor.
func pageAfter(ids []string, after string, limit int) []string {
	slices.Sort(ids)
	out := make([]string, 0, min(limit, len(ids)))
	for _, id := range ids {
		if len(out) == limit {
			break
		}
		if strings.Compare(id, after) > 0 {
			out = append(out, id)
		}
	}
	return out
}
