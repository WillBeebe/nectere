package posta

import (
	"context"
	"errors"
	"fmt"

	libposta "github.com/WillBeebe/posta"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// ExportOutboxFile writes an item's exact sealed bytes to a new file for manual
// delivery. The item becomes delivery_uncertain, because writing a file proves
// nothing about the recipient. Only an imported receipt marks it deposited.
// Exporting again writes the same bytes.
func (s *Service) ExportOutboxFile(ctx context.Context, outboxID, destPath string) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	item, err := s.GetOutboxItem(ctx, outboxID)
	if err != nil {
		return OutboxItem{}, err
	}
	// Any item may be exported if this contact allows offline files.
	check := item
	check.RouteID = RouteOfflineFile
	if _, err := s.sendRoute(ctx, check); err != nil {
		return item, err
	}
	if item.State != policy.OutboxQueued {
		if item.State != policy.OutboxDeliveryUncertain && item.State != policy.OutboxStagedDrop {
			return item, fmt.Errorf("%w: item is %s", ErrIllegalTransition, item.State)
		}
		raw, err := s.readVerifiedOutboxBytes(item)
		if err != nil {
			return item, err
		}
		return item, writeFileAtomic(destPath, raw, 0o600, false)
	}
	item, raw, err := s.BeginOutboxTransfer(ctx, outboxID, item.Revision)
	if err != nil {
		return item, err
	}
	if err := writeFileAtomic(destPath, raw, 0o600, false); err != nil {
		// Nothing was exported, so the item can go straight back to the queue.
		_, _, failErr := s.RecordOutboxAttemptFailed(ctx, outboxID, item.Revision, 0, "other")
		return item, errors.Join(err, failErr)
	}
	return s.RecordOutboxUncertain(ctx, outboxID, item.Revision, "other")
}

// ImportEnvelopeFile admits a manually carried envelope with the same checks as
// every other transport. The file is left where it is.
func (s *Service) ImportEnvelopeFile(ctx context.Context, path string) (AdmitResult, error) {
	if err := s.ensureOpen(); err != nil {
		return AdmitResult{}, err
	}
	raw, err := readBoundedRegularFile(path, s.pilot.MaxEnvelopeBytes)
	if err != nil {
		return AdmitResult{}, err
	}
	return s.ReceiveSealed(ctx, raw, RouteOfflineFile)
}

// ExportReceiptFile writes the signed deposit receipt for a received envelope.
func (s *Service) ExportReceiptFile(ctx context.Context, envelopeID, destPath string) error {
	receipt, err := s.GetDepositReceipt(ctx, envelopeID)
	if err != nil {
		return err
	}
	if receipt == nil {
		return fmt.Errorf("%w: no signed receipt yet; import the envelope again with the key unlocked", ErrKeyLocked)
	}
	raw, err := libposta.MarshalDepositReceipt(receipt)
	if err != nil {
		return err
	}
	return writeFileAtomic(destPath, raw, 0o600, false)
}

// ImportReceiptFile verifies a recipient's receipt against the matching outbox
// item and marks it deposited.
func (s *Service) ImportReceiptFile(ctx context.Context, path string) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	raw, err := readBoundedRegularFile(path, maxReceiptJSONBytes)
	if err != nil {
		return OutboxItem{}, err
	}
	receipt, err := libposta.UnmarshalDepositReceipt(raw)
	if err != nil {
		return OutboxItem{}, err
	}
	if receipt.Stage != libposta.DepositStageDepositedRecipient {
		return OutboxItem{}, fmt.Errorf("%w: only a recipient receipt proves delivery", libposta.ErrInvalidReceipt)
	}
	items, err := s.ListOutbox(ctx, ListOutboxFilter{ContactID: receipt.RecipientID, IncludeTerminal: true})
	if err != nil {
		return OutboxItem{}, err
	}
	for _, item := range items {
		if item.EnvelopeID == receipt.EnvelopeID {
			return s.recordReceipt(ctx, item.OutboxID, receipt, nil)
		}
	}
	return OutboxItem{}, ErrNotFound
}
