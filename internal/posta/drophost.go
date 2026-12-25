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

	libposta "github.com/WillBeebe/posta"
	"golang.org/x/sys/unix"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

const (
	dropEnvelopesDir  = "envelopes"
	dropReceiptsDir   = "receipts"
	dropRecordSuffix  = ".json"
	dropRecordSchema  = "nectere/posta-drop-record/v1"
	maxDropRecordSize = 128 << 10
)

// DropSpoolConfig configures an operator-owned drop host. The host keeps sealed
// envelopes for listed recipients from listed senders. It can see headers,
// timing and size, never contents, and it is not a general relay.
type DropSpoolConfig struct {
	Dir        string
	Signer     *libposta.PrivateIdentity // The host's own receipt-signing identity.
	Recipients []libposta.PublicIdentity
	Senders    []libposta.PublicIdentity
	Clock      func() time.Time
	// Caps default to the pilot limits: 100 per sender and recipient pair, 1,000 total.
	PairCap   int
	GlobalCap int
}

// DropSpool is a bounded store-and-forward spool. Each SSH connection runs its
// own process, so changes are serialized with a file lock.
type DropSpool struct {
	cfg        DropSpoolConfig
	dir        string
	recipients map[string]libposta.PublicIdentity
	senders    map[string]libposta.PublicIdentity
}

type dropRecord struct {
	Schema     string                       `json:"schema"`
	ExpiresAt  time.Time                    `json:"expires_at"`
	Descriptor *libposta.TransferDescriptor `json:"descriptor,omitempty"`
	Envelope   []byte                       `json:"envelope,omitempty"`
	Receipt    *libposta.DepositReceipt     `json:"receipt,omitempty"`
}

// OpenDropSpool opens or creates a drop-host spool in its own private directory.
func OpenDropSpool(cfg DropSpoolConfig) (*DropSpool, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, fmt.Errorf("%w: drop spool directory is required", ErrInvalidConfig)
	}
	if err := cfg.Signer.Validate(); err != nil {
		return nil, fmt.Errorf("drop spool signer: %w", err)
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.PairCap <= 0 {
		cfg.PairCap = 100
	}
	if cfg.GlobalCap <= 0 {
		cfg.GlobalCap = 1000
	}
	d := &DropSpool{cfg: cfg, recipients: map[string]libposta.PublicIdentity{}, senders: map[string]libposta.PublicIdentity{}}
	for _, set := range []struct {
		in  []libposta.PublicIdentity
		out map[string]libposta.PublicIdentity
	}{{cfg.Recipients, d.recipients}, {cfg.Senders, d.senders}} {
		for _, pub := range set.in {
			if err := pub.Validate(); err != nil {
				return nil, err
			}
			if _, dup := set.out[pub.ID]; dup {
				return nil, fmt.Errorf("%w: duplicate drop-host identity", ErrInvalidConfig)
			}
			set.out[pub.ID] = pub
		}
	}
	if err := ensurePrivateDir(cfg.Dir); err != nil {
		return nil, err
	}
	if err := rejectLegacyMailboxDir(cfg.Dir); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(filepath.Join(cfg.Dir, managedSpoolMetaFile)); err == nil {
		return nil, fmt.Errorf("%w: drop spool cannot share a managed inbox spool", ErrInvalidConfig)
	}
	d.dir = cfg.Dir
	return d, nil
}

// ServeExchange answers one request from peer, the identity the operator bound
// to this connection (for example in a forced command).
func (d *DropSpool) ServeExchange(ctx context.Context, peer string, stdin io.Reader, stdout io.Writer) error {
	return serveExchange(ctx, d, peer, stdin, stdout)
}

func (d *DropSpool) lock() (func(), error) {
	fd, err := unix.Open(filepath.Join(d.dir, ".lock"), unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("posta drop host: open lock: %w", err)
	}
	for {
		if err = unix.Flock(fd, unix.LOCK_EX); !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("posta drop host: lock: %w", err)
	}
	return func() { _ = unix.Close(fd) }, nil
}

// Paths use only operator-pinned identity IDs and validated envelope IDs.
func (d *DropSpool) envelopeDir(recipient, sender string) string {
	return filepath.Join(d.dir, dropEnvelopesDir, recipient, sender)
}

func (d *DropSpool) receiptPath(sender, envelopeID string) string {
	return filepath.Join(d.dir, dropReceiptsDir, sender, envelopeID+dropRecordSuffix)
}

func readDropRecord(path string) (dropRecord, error) {
	var rec dropRecord
	raw, err := readBoundedRegularFile(path, maxDropRecordSize)
	if err != nil {
		return rec, err
	}
	if err := decodeStrictJSON(raw, &rec); err != nil || rec.Schema != dropRecordSchema {
		return rec, ErrCorruptSpoolFile
	}
	return rec, nil
}

func writeDropRecord(path string, rec dropRecord, overwrite bool) error {
	rec.Schema = dropRecordSchema
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	for _, dir := range []string{filepath.Dir(filepath.Dir(path)), filepath.Dir(path)} {
		if err := ensurePrivateDir(dir); err != nil {
			return err
		}
	}
	return writeFileAtomic(path, raw, 0o600, overwrite)
}

func recordIDs(dir string) []string {
	entries, _ := os.ReadDir(dir)
	var ids []string
	for _, e := range entries {
		id := strings.TrimSuffix(e.Name(), dropRecordSuffix)
		if id != e.Name() && validateSafeID(id) == nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// pruneLocked deletes expired records and returns the number of live envelopes.
func (d *DropSpool) pruneLocked(now time.Time) int {
	live := 0
	for recipient := range d.recipients {
		for sender := range d.senders {
			dir := d.envelopeDir(recipient, sender)
			for _, id := range recordIDs(dir) {
				path := filepath.Join(dir, id+dropRecordSuffix)
				if rec, err := readDropRecord(path); err == nil && !now.Before(rec.ExpiresAt) {
					_ = os.Remove(path)
					continue
				}
				live++
			}
		}
	}
	for sender := range d.senders {
		for _, id := range recordIDs(filepath.Join(d.dir, dropReceiptsDir, sender)) {
			path := d.receiptPath(sender, id)
			if rec, err := readDropRecord(path); err == nil && !now.Before(rec.ExpiresAt) {
				_ = os.Remove(path)
			}
		}
	}
	return live
}

func (d *DropSpool) stage(_ context.Context, peer string, desc *libposta.TransferDescriptor, raw []byte) (*libposta.DepositReceipt, error) {
	sender, okSender := d.senders[peer]
	recipient, okRecipient := d.recipients[desc.RecipientID]
	if !okSender || !okRecipient || desc.SenderID != peer {
		return nil, ErrPolicyDenied
	}
	now := d.cfg.Clock().UTC()
	if err := libposta.VerifyTransferDescriptor(desc, recipient, sender, libposta.TransferVerifyOptions{Now: now, MaxBytes: libposta.MaxEnvelopeBytes}); err != nil {
		return nil, err
	}
	if err := libposta.VerifyTransferDescriptorBytes(desc, raw, libposta.MaxEnvelopeBytes); err != nil {
		return nil, err
	}
	env, err := libposta.UnmarshalEnvelopeBounded(raw, libposta.MaxEnvelopeBytes)
	if err != nil {
		return nil, err
	}
	if err := libposta.Verify(env, recipient, sender, libposta.OpenOptions{Now: now}); err != nil {
		return nil, err
	}
	expires, err := time.Parse(time.RFC3339Nano, env.ExpiresAt)
	if err != nil {
		return nil, err
	}
	if expires.Sub(now) > policy.MaxTTL {
		return nil, ErrPolicyDenied
	}

	unlock, err := d.lock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	live := d.pruneLocked(now)
	// Already collected: hand back the recipient's own receipt.
	if rec, err := readDropRecord(d.receiptPath(peer, env.EnvelopeID)); err == nil && rec.Receipt.MatchesEnvelope(env) == nil {
		return rec.Receipt, nil
	}
	dir := d.envelopeDir(recipient.ID, peer)
	path := filepath.Join(dir, env.EnvelopeID+dropRecordSuffix)
	existing, err := readDropRecord(path)
	switch {
	case err == nil:
		if existing.Descriptor == nil || existing.Descriptor.EnvelopeDigest != desc.EnvelopeDigest || !slices.Equal(existing.Envelope, raw) {
			return nil, ErrConflict
		}
	case errors.Is(err, os.ErrNotExist):
		if live >= d.cfg.GlobalCap || len(recordIDs(dir)) >= d.cfg.PairCap {
			return nil, ErrQuotaExceeded
		}
		if err := writeDropRecord(path, dropRecord{ExpiresAt: expires.UTC(), Descriptor: desc, Envelope: raw}, false); err != nil {
			return nil, err
		}
	default:
		return nil, err
	}
	return libposta.NewDepositReceipt(d.cfg.Signer, env, libposta.DepositStageStagedDropHost, now)
}

func (d *DropSpool) list(_ context.Context, peer, after string, limit int) ([]*libposta.TransferDescriptor, error) {
	if _, ok := d.recipients[peer]; !ok {
		return nil, ErrPolicyDenied
	}
	unlock, err := d.lock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	d.pruneLocked(d.cfg.Clock().UTC())
	byID := map[string][]*libposta.TransferDescriptor{}
	var ids []string
	for sender := range d.senders {
		dir := d.envelopeDir(peer, sender)
		for _, id := range recordIDs(dir) {
			if rec, err := readDropRecord(filepath.Join(dir, id+dropRecordSuffix)); err == nil && rec.Descriptor != nil {
				if byID[id] == nil {
					ids = append(ids, id)
				}
				byID[id] = append(byID[id], rec.Descriptor)
			}
		}
	}
	var out []*libposta.TransferDescriptor
	for _, id := range pageAfter(ids, after, limit) {
		out = append(out, byID[id]...)
	}
	return out, nil
}

// find returns the only staged record with envelopeID for recipient peer.
func (d *DropSpool) find(peer, envelopeID string) (dropRecord, string, error) {
	if _, ok := d.recipients[peer]; !ok || validateSafeID(envelopeID) != nil {
		return dropRecord{}, "", ErrPolicyDenied
	}
	var found dropRecord
	var foundPath string
	for sender := range d.senders {
		path := filepath.Join(d.envelopeDir(peer, sender), envelopeID+dropRecordSuffix)
		rec, err := readDropRecord(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return dropRecord{}, "", err
		}
		if foundPath != "" {
			return dropRecord{}, "", ErrConflict // Two senders reused one ID.
		}
		found, foundPath = rec, path
	}
	if foundPath == "" || !d.cfg.Clock().Before(found.ExpiresAt) {
		return dropRecord{}, "", ErrNotFound
	}
	return found, foundPath, nil
}

func (d *DropSpool) read(_ context.Context, peer, envelopeID string) ([]byte, error) {
	rec, _, err := d.find(peer, envelopeID)
	return rec.Envelope, err
}

// ack removes a staged envelope only against the recipient's own signed receipt,
// and keeps that receipt for the sender to collect.
func (d *DropSpool) ack(_ context.Context, peer string, receipt *libposta.DepositReceipt) error {
	unlock, err := d.lock()
	if err != nil {
		return err
	}
	defer unlock()
	rec, path, err := d.find(peer, receipt.EnvelopeID)
	if err != nil {
		return err
	}
	env, err := libposta.UnmarshalEnvelopeBounded(rec.Envelope, libposta.MaxEnvelopeBytes)
	if err != nil {
		return err
	}
	if receipt.Stage != libposta.DepositStageDepositedRecipient {
		return libposta.ErrInvalidReceipt
	}
	if err := receipt.MatchesEnvelope(env); err != nil {
		return err
	}
	recipient := d.recipients[peer]
	if err := libposta.VerifyDepositReceipt(receipt, recipient, d.senders[env.SenderID], recipient, libposta.OpenOptions{Now: d.cfg.Clock().UTC()}); err != nil {
		return err
	}
	// Save the receipt first: a crash in between leaves the envelope to be
	// pulled and acknowledged again, never lost.
	if err := writeDropRecord(d.receiptPath(env.SenderID, env.EnvelopeID), dropRecord{ExpiresAt: rec.ExpiresAt, Receipt: receipt}, true); err != nil {
		return err
	}
	return os.Remove(path)
}

func (d *DropSpool) receipt(_ context.Context, peer, envelopeID string) (*libposta.DepositReceipt, error) {
	if _, ok := d.senders[peer]; !ok || validateSafeID(envelopeID) != nil {
		return nil, ErrPolicyDenied
	}
	rec, err := readDropRecord(d.receiptPath(peer, envelopeID))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil // Not collected yet.
	}
	return rec.Receipt, err
}

// sendDrop stages an item, or for an already staged item asks whether the
// recipient has collected it.
func (c *Courier) sendDrop(ctx context.Context, alias string, item OutboxItem) (*libposta.DepositReceipt, error) {
	if item.State == policy.OutboxStagedDrop {
		resp, err := c.exchange(ctx, alias, exchangeRequest{Op: opReceipt, EnvelopeID: item.EnvelopeID})
		return resp.Receipt, err
	}
	desc, err := c.svc.CreateTransferDescriptor(ctx, item.OutboxID, time.Time{})
	if err != nil {
		return nil, err
	}
	raw, err := c.svc.readVerifiedOutboxBytes(item)
	if err != nil {
		return nil, err
	}
	resp, err := c.exchange(ctx, alias, exchangeRequest{Op: opStage, Descriptor: desc, Envelope: raw})
	return resp.Receipt, err
}
