package state

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/adapter"
)

// Reuse the external-effect vocabulary; this is a record/inspection contract,
// not a second dispatch engine. Domain checkpoints remain linked to one ID.
const (
	OperationIntended    = adapter.EffectPhaseIntended
	OperationDispatching = adapter.EffectPhaseDispatching
	OperationConfirmed   = adapter.EffectPhaseConfirmed
	OperationUnknown     = adapter.EffectPhaseUnknown
	OperationQuarantined = adapter.EffectPhaseQuarantined
)

var (
	ErrInvalidOperation  = errors.New("invalid durable operation")
	ErrOperationConflict = errors.New("durable operation revision or identity conflict")
)

type OperationRecord struct {
	FormatVersion        int       `json:"format_version"`
	OperationID          string    `json:"operation_id"`
	Revision             uint64    `json:"revision"`
	Kind                 string    `json:"kind"`
	Phase                string    `json:"phase"`
	Actor                string    `json:"actor"`
	FenceOwner           string    `json:"fence_owner"`
	RootSwarmID          string    `json:"root_swarm_id"`
	SwarmID              string    `json:"swarm_id"`
	TaskName             string    `json:"task_name,omitempty"`
	ChildSwarmID         string    `json:"child_swarm_id,omitempty"`
	ExpectedGeneration   uint64    `json:"expected_generation"`
	ExpectedProtocolHead string    `json:"expected_protocol_head,omitempty"`
	ExpectedStatus       string    `json:"expected_status,omitempty"`
	PayloadHash          string    `json:"payload_hash"`
	GrantHash            string    `json:"grant_hash,omitempty"`
	EvidenceHash         string    `json:"evidence_hash,omitempty"`
	AllocationIDs        []string  `json:"allocation_ids,omitempty"`
	StagingRefs          []string  `json:"staging_refs,omitempty"`
	CompletedStages      []string  `json:"completed_stages,omitempty"`
	LastVerifiedReceipt  []byte    `json:"last_verified_receipt,omitempty"`
	ReceiptHash          string    `json:"receipt_hash,omitempty"`
	CreatedAt            time.Time `json:"created_at"`
	UpdatedAt            time.Time `json:"updated_at"`
	Reason               string    `json:"reason,omitempty"`
}

func CloneOperationRecord(record OperationRecord) OperationRecord {
	record.AllocationIDs = slices.Clone(record.AllocationIDs)
	record.StagingRefs = slices.Clone(record.StagingRefs)
	record.CompletedStages = slices.Clone(record.CompletedStages)
	record.LastVerifiedReceipt = slices.Clone(record.LastVerifiedReceipt)
	return record
}

func OperationDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func DecodeOperationRecord(raw []byte) (OperationRecord, error) {
	var record OperationRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return record, fmt.Errorf("%w: decode record: %v", ErrInvalidOperation, err)
	}
	if err := ValidateOperationRecord(record); err != nil {
		return record, err
	}
	return record, nil
}

func ValidateOperationRecord(record OperationRecord) error {
	invalid := func(reason string) error {
		return fmt.Errorf("%w %q: %s", ErrInvalidOperation, record.OperationID, reason)
	}
	if record.FormatVersion != OperationFormatVersion {
		return invalid("unsupported format version")
	}
	if record.Revision == 0 || strings.TrimSpace(record.OperationID) == "" || strings.TrimSpace(record.Kind) == "" ||
		strings.TrimSpace(record.Actor) == "" || strings.TrimSpace(record.FenceOwner) == "" ||
		strings.TrimSpace(record.RootSwarmID) == "" || strings.TrimSpace(record.SwarmID) == "" {
		return invalid("missing revision, identity, actor, or scope")
	}
	if record.CreatedAt.IsZero() || record.UpdatedAt.Before(record.CreatedAt) {
		return invalid("invalid timestamps")
	}
	for _, hash := range []string{record.PayloadHash, record.GrantHash, record.EvidenceHash, record.ReceiptHash} {
		if hash == "" {
			continue
		}
		decoded, err := hex.DecodeString(hash)
		if err != nil || len(decoded) != sha256.Size || hash != strings.ToLower(hash) {
			return invalid("invalid SHA-256 binding")
		}
	}
	if record.PayloadHash == "" {
		return invalid("missing payload binding")
	}
	if len(record.LastVerifiedReceipt) > 0 {
		if record.ReceiptHash != OperationDigest(record.LastVerifiedReceipt) {
			return invalid("receipt bytes do not match binding")
		}
	} else if record.ReceiptHash != "" {
		return invalid("receipt hash without receipt bytes")
	}
	switch record.Phase {
	case OperationIntended, OperationDispatching:
	case OperationConfirmed:
		if len(record.LastVerifiedReceipt) == 0 {
			return invalid("confirmation requires a verified receipt")
		}
	case OperationUnknown, OperationQuarantined:
		if strings.TrimSpace(record.Reason) == "" {
			return invalid("uncertain outcome requires a reason")
		}
	default:
		return invalid("unsupported operation phase")
	}
	return nil
}
