package posta

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	libposta "github.com/WillBeebe/posta"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

var (
	// ErrOperatorAction means the item stays queued until the operator acts, for
	// example by opening an approved SSH connection.
	ErrOperatorAction = errors.New("posta transport: operator action required")
	// ErrRefused means the far side answered and did not accept the request.
	ErrRefused = errors.New("posta transport: refused by peer")
)

// Courier moves already-sealed bytes over operator-approved routes. It never
// seals, opens or decides, and it only runs when called.
type Courier struct {
	svc    *Service
	remote remoteRunner
	// dropHosts pins each drop host's receipt-signing identity by SSH alias.
	dropHosts map[string]libposta.PublicIdentity
	jitter    func() int64
}

// NewCourier builds a Courier. dropHosts may be nil when drop hosts are not used.
func NewCourier(svc *Service, client *SSHClient, dropHosts map[string]libposta.PublicIdentity) (*Courier, error) {
	if svc == nil || client == nil {
		return nil, fmt.Errorf("%w: service and SSH client are required", ErrInvalidConfig)
	}
	return newCourier(svc, client, dropHosts)
}

func newCourier(svc *Service, remote remoteRunner, dropHosts map[string]libposta.PublicIdentity) (*Courier, error) {
	for alias, pub := range dropHosts {
		if !sshAliasPattern.MatchString(alias) {
			return nil, fmt.Errorf("%w: invalid drop-host alias", ErrInvalidConfig)
		}
		if err := pub.Validate(); err != nil {
			return nil, err
		}
	}
	return &Courier{
		svc: svc, remote: remote, dropHosts: dropHosts,
		jitter: func() int64 { return rand.Int64N(5001) - 2500 },
	}, nil
}

// DeliveryReport summarizes one DeliverDue pass without naming peers or routes.
type DeliveryReport struct {
	Deposited     int `json:"deposited"`
	Staged        int `json:"staged"`
	Uncertain     int `json:"uncertain"`
	Refused       int `json:"refused"`
	NeedsOperator int `json:"needs_operator"`
	Failed        int `json:"failed"`
}

// DeliverDue attempts each due outbound item once. Portus and offline-file items
// are skipped: the recipient or the operator moves those.
func (c *Courier) DeliverDue(ctx context.Context, limit int) (DeliveryReport, error) {
	var rep DeliveryReport
	due, err := c.svc.ListDueOutbox(ctx, limit)
	if err != nil {
		return rep, err
	}
	// Uncertain items are reconciled by offering the same bytes again; receivers
	// are idempotent. Staged items are polled for the recipient's receipt.
	open, err := c.svc.ListOutbox(ctx, ListOutboxFilter{States: []string{policy.OutboxDeliveryUncertain, policy.OutboxStagedDrop}})
	if err != nil {
		return rep, err
	}
	now := c.svc.now()
	for _, item := range open {
		if !item.NextRetryAt.After(now) && item.ExpiresAt.After(now) {
			due = append(due, item)
		}
	}
	for _, item := range due {
		if ctx.Err() != nil {
			return rep, ctx.Err()
		}
		if item.RouteID != RouteDirectSSH && item.RouteID != RouteDropHost {
			continue
		}
		got, err := c.Deliver(ctx, item.OutboxID)
		switch {
		case errors.Is(err, ErrOperatorAction):
			rep.NeedsOperator++
		case errors.Is(err, ErrRefused):
			rep.Refused++
		case err != nil:
			rep.Failed++
		case got.State == policy.OutboxDeposited:
			rep.Deposited++
		case got.State == policy.OutboxStagedDrop:
			rep.Staged++
		default:
			rep.Uncertain++
		}
	}
	return rep, nil
}

// Deliver makes one attempt for a queued, uncertain or staged item. A nil error
// with state delivery_uncertain means the outcome is unknown, not that it failed.
func (c *Courier) Deliver(ctx context.Context, outboxID string) (OutboxItem, error) {
	item, err := c.svc.GetOutboxItem(ctx, outboxID)
	if err != nil {
		return OutboxItem{}, err
	}
	alias, err := c.svc.sendRoute(ctx, item)
	if err != nil {
		return item, err
	}
	switch item.RouteID {
	case RouteDirectSSH:
	case RouteDropHost:
		if _, ok := c.dropHosts[alias]; !ok {
			return item, fmt.Errorf("%w: drop host identity is not pinned", ErrTrustBlocked)
		}
	default:
		return item, fmt.Errorf("%w: route is not delivered by push", ErrPolicyDenied)
	}
	if err := c.remote.Ready(ctx, alias); err != nil {
		return item, err
	}

	var raw []byte
	switch item.State {
	case policy.OutboxQueued:
		if item, raw, err = c.svc.BeginOutboxTransfer(ctx, outboxID, item.Revision); err != nil {
			return item, err
		}
	case policy.OutboxDeliveryUncertain, policy.OutboxStagedDrop:
		if raw, err = c.svc.readVerifiedOutboxBytes(item); err != nil {
			return item, err
		}
	default:
		return item, fmt.Errorf("%w: item is %s", ErrIllegalTransition, item.State)
	}

	var receipt *libposta.DepositReceipt
	var sendErr error
	if item.RouteID == RouteDirectSSH {
		receipt, sendErr = c.sendDirect(ctx, alias, raw)
	} else {
		receipt, sendErr = c.sendDrop(ctx, alias, item)
	}
	// The peer may already have stored the bytes, so record the outcome even if
	// the caller has gone away.
	recCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if receipt != nil {
		var dropPub *libposta.PublicIdentity
		if pub, ok := c.dropHosts[alias]; ok && item.RouteID == RouteDropHost {
			dropPub = &pub
		}
		got, err := c.svc.recordReceipt(recCtx, outboxID, receipt, dropPub)
		if err == nil {
			if got.State == policy.OutboxStagedDrop {
				err = c.svc.postponeOutbox(recCtx, outboxID, c.jitter())
			}
			return got, err
		}
		// A receipt that does not verify proves nothing about delivery.
		sendErr = err
	}
	return c.settleWithoutReceipt(recCtx, outboxID, sendErr)
}

func (c *Courier) settleWithoutReceipt(ctx context.Context, outboxID string, sendErr error) (OutboxItem, error) {
	refused := errors.Is(sendErr, ErrRefused)
	for range 3 {
		item, err := c.svc.GetOutboxItem(ctx, outboxID)
		if err != nil {
			return OutboxItem{}, err
		}
		if item.State != policy.OutboxTransferring {
			// Either a repeat attempt, or a reconcile pass marked this send
			// uncertain while it was running. A refusal now does not prove an
			// earlier attempt was not stored, so keep the state and back off.
			if err := c.svc.postponeOutbox(ctx, outboxID, c.jitter()); err != nil {
				return item, err
			}
			if refused {
				return item, ErrRefused
			}
			return item, nil
		}
		if refused {
			item, _, err = c.svc.RecordOutboxAttemptFailed(ctx, outboxID, item.Revision, c.jitter(), "other")
		} else {
			item, err = c.svc.RecordOutboxUncertain(ctx, outboxID, item.Revision, "other")
		}
		if errors.Is(err, ErrCASMismatch) {
			continue
		}
		if err != nil {
			return item, err
		}
		if refused {
			return item, ErrRefused
		}
		return item, c.svc.postponeOutbox(ctx, outboxID, c.jitter())
	}
	return OutboxItem{}, ErrCASMismatch
}

func (c *Courier) sendDirect(ctx context.Context, alias string, raw []byte) (*libposta.DepositReceipt, error) {
	out, err := c.remote.Run(ctx, alias, remoteReceive, raw, maxReceiveResponse)
	if err != nil {
		return nil, err
	}
	resp, err := parseReceiveResponse(out)
	if err != nil {
		return nil, err
	}
	switch resp.Outcome {
	case receiveStored:
		return resp.Receipt, nil
	case receiveUnsigned:
		return nil, errors.New("posta transport: stored without a signed receipt")
	case receiveRetry, receiveDenied:
		return nil, ErrRefused
	default:
		return nil, errors.New("posta transport: unknown receive outcome")
	}
}

// sendRoute re-resolves the operator's route for an item at send time, so a
// removed route or revoked contact takes effect on queued mail.
func (s *Service) sendRoute(ctx context.Context, item OutboxItem) (string, error) {
	if !s.enabled {
		return "", ErrServiceDisabled
	}
	meta, err := readServiceMetaDB(ctx, s.db)
	if err != nil {
		return "", err
	}
	now := s.now()
	switch {
	case meta.ReviewOnlyMode || s.keyringRollbackErr != nil:
		return "", ErrReviewOnlyMode
	case now.Unix() < meta.HighWaterSec:
		return "", ErrClockRollback
	case !now.Before(item.ExpiresAt):
		return "", libposta.ErrExpired
	case s.isOutboxKeyBlocked(item, now):
		return "", ErrTrustBlocked
	}
	contact, err := s.GetContact(ctx, item.ContactID)
	if err != nil {
		return "", err
	}
	if !contact.Approved || contact.Status != ContactStatusApproved || !containsString(contact.AllowedRoutes, item.RouteID) {
		return "", fmt.Errorf("%w: route is no longer approved for this contact", ErrPolicyDenied)
	}
	alias := contact.SSHHostAlias
	if item.RouteID == RouteDropHost {
		alias = contact.DropHostAlias
	}
	if (item.RouteID == RouteDirectSSH || item.RouteID == RouteDropHost) && alias == "" {
		return "", fmt.Errorf("%w: no host alias is mapped for this contact", ErrOperatorAction)
	}
	return alias, nil
}

// recordReceipt verifies a receipt and records the stage it proves. It tolerates
// a concurrent reconcile pass, which moves in-flight items to delivery_uncertain.
func (s *Service) recordReceipt(ctx context.Context, outboxID string, receipt *libposta.DepositReceipt, dropPub *libposta.PublicIdentity) (OutboxItem, error) {
	if receipt == nil {
		return OutboxItem{}, libposta.ErrInvalidReceipt
	}
	target := policy.OutboxDeposited
	if receipt.Stage == libposta.DepositStageStagedDropHost {
		target = policy.OutboxStagedDrop
	}
	for range 3 {
		item, err := s.GetOutboxItem(ctx, outboxID)
		if err != nil {
			return OutboxItem{}, err
		}
		// Verify first, so a bad receipt cannot change any state.
		if err := s.verifyOutboxReceipt(item, receipt, target, dropPub, s.now()); err != nil {
			return item, err
		}
		if item.State == target || item.State == policy.OutboxDeposited {
			return item, nil
		}
		if item.State == policy.OutboxQueued {
			if item, _, err = s.BeginOutboxTransfer(ctx, outboxID, item.Revision); errors.Is(err, ErrCASMismatch) {
				continue
			} else if err != nil {
				return item, err
			}
		}
		item, err = s.completeOutboxDelivery(ctx, outboxID, item.Revision, target, receipt, dropPub)
		if errors.Is(err, ErrCASMismatch) {
			continue
		}
		return item, err
	}
	return OutboxItem{}, ErrCASMismatch
}

// postponeOutbox applies the retry backoff to an uncertain or staged item
// without changing its delivery state.
func (s *Service) postponeOutbox(ctx context.Context, outboxID string, jitterBps int64) error {
	item, err := s.GetOutboxItem(ctx, outboxID)
	if err != nil {
		return err
	}
	if item.State != policy.OutboxDeliveryUncertain && item.State != policy.OutboxStagedDrop {
		return nil
	}
	attempt := item.AttemptCount + 1
	out, err := policy.TryEvalRetryBackoff(policy.RetryBackoffIn{
		Attempt: attempt, NowSec: s.now().Unix(), ExpiresAtSec: item.ExpiresAt.Unix(),
		MinBackoffSec: s.pilot.MinRetryBackoffSec, MaxBackoffSec: s.pilot.MaxRetryBackoffSec, JitterBps: jitterBps,
	})
	if err != nil {
		return err
	}
	next := item.ExpiresAt.Unix() // No further attempt fits before expiry.
	if out.ShouldRetry {
		next = out.NextRetrySec
	}
	_, err = s.db.ExecContext(ctx, `
		UPDATE outbox_items SET attempt_count = ?, next_retry_sec = ?
		WHERE outbox_id = ? AND revision = ?
	`, attempt, next, outboxID, item.Revision)
	return err
}

// ReceiveSealed admits envelope bytes from any transport through the normal
// admission checks. If an envelope was first stored while the local key was
// locked, a later delivery of the same bytes produces the missing receipt.
func (s *Service) ReceiveSealed(ctx context.Context, raw []byte, source string) (AdmitResult, error) {
	res, err := s.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{Source: source, AllowReservedHeadroom: true})
	if err != nil || res.Receipt != nil {
		return res, err
	}
	env, err := libposta.UnmarshalEnvelopeBounded(raw, int(s.pilot.MaxEnvelopeBytes))
	if err != nil {
		return res, err
	}
	priv, err := s.getRecipientPrivateKey(env.RecipientID, env.RecipientFingerprint)
	if err != nil {
		return res, nil // Still locked. The envelope is stored; only the receipt waits.
	}
	receipt, err := libposta.NewDepositReceipt(priv, env, libposta.DepositStageDepositedRecipient, s.now())
	if err != nil {
		return res, err
	}
	data, err := libposta.MarshalDepositReceipt(receipt)
	if err != nil {
		return res, err
	}
	if _, err := s.db.ExecContext(ctx, `
		UPDATE inbox_items SET receipt_json = ? WHERE envelope_id = ? AND envelope_digest = ? AND receipt_json = ''
	`, string(data), res.EnvelopeID, res.EnvelopeDigest); err != nil {
		return res, err
	}
	// Return the stored receipt, in case another process signed one first.
	if res.Receipt, err = s.GetDepositReceipt(ctx, res.EnvelopeID); err != nil {
		return res, err
	}
	res.TransportOnly = res.Receipt == nil
	return res, nil
}
