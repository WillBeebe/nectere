package correctiondrill

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	_ "modernc.org/sqlite"
)

var (
	errSlotReservationConflict = errors.New("correctiondrill: slot reservation held by unresolved prior duty")
	errGrantDenied             = errors.New("correctiondrill: live host grant denied")
	errBranchPartitioned       = errors.New("correctiondrill: remote source partitioned; current verified version required")
	errBranchFenced            = errors.New("correctiondrill: branch advice fenced pending verified rebuild")
	errClaimRevisionRollback   = errors.New("correctiondrill: claim revision omitted or regressed below floor")
	errBranchAlreadyRegistered = errors.New("correctiondrill: branch already registered")
	errInvalidHostBranchInput  = errors.New("correctiondrill: invalid host branch input")
)

// HostSourceHead records the latest durable correction head applied to one
// source claim on a branch inside HostCommitStore.
type HostSourceHead struct {
	SourceClaimID  string `json:"source_claim_id"`
	Revision       uint64 `json:"revision"`
	EvidenceDigest string `json:"evidence_digest"`
	IntentID       string `json:"intent_id"`
	Partitioned    bool   `json:"partitioned,omitempty"`
}

// HostBranchRow stores one pinned branch binding in SQLite WAL.
type HostBranchRow struct {
	Tenant                  string
	Scope                   string
	BranchID                string
	Room                    string
	ObservedGen             uint64
	AdvisoryGen             uint64
	PolicyRevision          string
	DecisionID              string
	AdvicePin               string
	ClaimRevisions          map[string]uint64
	MinClaimRevisions       map[string]uint64
	Fenced                  bool
	FencedGen               uint64
	FencedReason            string
	Partitioned             bool
	RemoteVerified          bool
	RemoteVersionDigest     string
	CorrectionSeq           uint64
	CorrectionHead          string
	VerifiedCorrectionHead  string
	PendingCorrectionDigest string
	SourceHeads             map[string]HostSourceHead
	RefreshCount            uint64
}

// HostNotifyIntentRow stores a durable Eventum notification intent committed
// atomically alongside synchronous host fencing.
type HostNotifyIntentRow struct {
	IntentID        string
	Tenant          string
	Scope           string
	SourceClaimID   string
	PriorRevision   uint64
	CurrentRevision uint64
	EvidenceDigest  string
	EventumEventID  string
	OccurredAtUTC   string
	Delivered       bool
	Acknowledged    bool
	Attempts        int
}

// HostAuditRow preserves an immutable historical decision + old support record.
type HostAuditRow struct {
	AuditID        string
	Tenant         string
	Scope          string
	BranchID       string
	DecisionID     string
	SlotID         string
	ObservedGen    uint64
	AdvisoryGen    uint64
	PolicyRevision string
	AdvicePin      string
	SupportDigest  string
	ClaimRevisions map[string]uint64
	Historical     bool
}

// HostSlotRow tracks emitted slots, settled effects, and held uncertain slot
// reservations durably across process restarts.
type HostSlotRow struct {
	SlotID       string
	DecisionID   string
	ActionID     string
	Scope        string
	BranchID     string
	TaskName     string
	TaskGen      uint64
	Status       string // "emitted" | "uncertain_held" | "settled" | "refused"
	ReceiptRef   string
	CostUnits    int
	ConflictKey  string
	RefusalCause string
}

// HostCommitStore is the real SQLite WAL durable host store for the L03
// correction drill. It enforces single-commit synchronous fencing + Eventum
// notify intent durability, live grant checks, slot reservation isolation, and
// immutable decision audit preservation across restart/reopen.
type HostCommitStore struct {
	mu   sync.Mutex
	db   *sql.DB
	path string
}

// OpenHostCommitStore opens or initializes the durable SQLite WAL host store.
func OpenHostCommitStore(dbPath string) (*HostCommitStore, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open host commit store: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	for _, pragma := range []string{
		`PRAGMA journal_mode=WAL;`,
		`PRAGMA synchronous=FULL;`,
		`PRAGMA busy_timeout=5000;`,
	} {
		if _, err := db.Exec(pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("host store pragma: %w", err)
		}
	}
	schema := `
CREATE TABLE IF NOT EXISTS branch_bindings (
	tenant                   TEXT NOT NULL,
	scope                    TEXT NOT NULL,
	branch_id                TEXT NOT NULL,
	room                     TEXT NOT NULL,
	observed_gen             INTEGER NOT NULL,
	advisory_gen             INTEGER NOT NULL,
	policy_revision          TEXT NOT NULL,
	decision_id              TEXT NOT NULL,
	advice_pin               TEXT NOT NULL,
	claim_revisions_json     TEXT NOT NULL,
	min_claim_revisions_json TEXT NOT NULL DEFAULT '{}',
	fenced                   INTEGER NOT NULL DEFAULT 0,
	fenced_gen               INTEGER NOT NULL DEFAULT 0,
	fenced_reason            TEXT NOT NULL DEFAULT '',
	partitioned              INTEGER NOT NULL DEFAULT 0,
	remote_verified          INTEGER NOT NULL DEFAULT 0,
	remote_version_digest    TEXT NOT NULL DEFAULT '',
	correction_seq            INTEGER NOT NULL DEFAULT 0,
	correction_head           TEXT NOT NULL DEFAULT '',
	verified_correction_head  TEXT NOT NULL DEFAULT '',
	pending_correction_digest TEXT NOT NULL DEFAULT '',
	source_heads_json         TEXT NOT NULL DEFAULT '{}',
	refresh_count             INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (tenant, scope, branch_id)
);
CREATE TABLE IF NOT EXISTS notify_intents (
	intent_id        TEXT PRIMARY KEY,
	tenant           TEXT NOT NULL,
	scope            TEXT NOT NULL,
	source_claim_id  TEXT NOT NULL,
	prior_revision   INTEGER NOT NULL,
	current_revision INTEGER NOT NULL,
	evidence_digest  TEXT NOT NULL,
	eventum_event_id TEXT NOT NULL,
	occurred_at_utc  TEXT NOT NULL,
	delivered        INTEGER NOT NULL DEFAULT 0,
	acknowledged     INTEGER NOT NULL DEFAULT 0,
	attempts         INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS decision_audit (
	audit_id             TEXT PRIMARY KEY,
	tenant               TEXT NOT NULL,
	scope                TEXT NOT NULL,
	branch_id            TEXT NOT NULL,
	decision_id          TEXT NOT NULL,
	slot_id              TEXT NOT NULL,
	observed_gen         INTEGER NOT NULL,
	advisory_gen         INTEGER NOT NULL,
	policy_revision      TEXT NOT NULL,
	advice_pin           TEXT NOT NULL,
	support_digest       TEXT NOT NULL,
	claim_revisions_json TEXT NOT NULL,
	historical           INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS live_grants (
	grant_key TEXT PRIMARY KEY,
	allowed   INTEGER NOT NULL,
	reason    TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS slot_reservations (
	slot_id       TEXT PRIMARY KEY,
	decision_id   TEXT NOT NULL,
	action_id     TEXT NOT NULL,
	scope         TEXT NOT NULL,
	branch_id     TEXT NOT NULL,
	task_name     TEXT NOT NULL,
	task_gen      INTEGER NOT NULL,
	status        TEXT NOT NULL,
	receipt_ref   TEXT NOT NULL DEFAULT '',
	cost_units    INTEGER NOT NULL DEFAULT 0,
	conflict_key  TEXT NOT NULL,
	refusal_cause TEXT NOT NULL DEFAULT ''
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init host store schema: %w", err)
	}
	return &HostCommitStore{db: db, path: dbPath}, nil
}

// Close closes the underlying SQLite database cleanly.
func (s *HostCommitStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

func (s *HostCommitStore) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("host commit store closed")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// RegisterBranch inserts an initial unfenced branch binding into SQLite.
// Registration is strictly insert-only: duplicate keys are rejected without
// modifying existing floors, fences, partition flags, or correction heads.
func (s *HostCommitStore) RegisterBranch(ctx context.Context, row HostBranchRow) error {
	if strings.TrimSpace(row.Tenant) == "" || row.Tenant != strings.TrimSpace(row.Tenant) ||
		strings.TrimSpace(row.Scope) == "" || row.Scope != strings.TrimSpace(row.Scope) ||
		strings.TrimSpace(row.BranchID) == "" || row.BranchID != strings.TrimSpace(row.BranchID) ||
		strings.TrimSpace(row.Room) == "" || row.Room != strings.TrimSpace(row.Room) ||
		strings.TrimSpace(row.PolicyRevision) == "" || row.PolicyRevision != strings.TrimSpace(row.PolicyRevision) ||
		strings.TrimSpace(row.DecisionID) == "" || row.DecisionID != strings.TrimSpace(row.DecisionID) {
		return fmt.Errorf("%w: tenant, scope, branch_id, room, policy_revision, and decision_id are required", errInvalidHostBranchInput)
	}
	if row.ObservedGen == 0 || row.AdvisoryGen == 0 {
		return fmt.Errorf("%w: observed_gen and advisory_gen must be >= 1", errInvalidHostBranchInput)
	}
	if !isLowerHex64Str(row.AdvicePin) {
		return fmt.Errorf("%w: advice_pin must be lowercase 64-hex", errInvalidHostBranchInput)
	}
	if len(row.ClaimRevisions) == 0 {
		return fmt.Errorf("%w: branch claim_revisions must be non-empty", errInvalidHostBranchInput)
	}
	for cid, rev := range row.ClaimRevisions {
		if strings.TrimSpace(cid) == "" || rev == 0 {
			return fmt.Errorf("%w: claim %q revision must be >= 1", errInvalidHostBranchInput, cid)
		}
	}
	for cid, rev := range row.MinClaimRevisions {
		if strings.TrimSpace(cid) == "" || rev == 0 {
			return fmt.Errorf("%w: min claim %q revision must be >= 1", errInvalidHostBranchInput, cid)
		}
	}
	if row.Fenced || row.FencedGen != 0 || row.FencedReason != "" ||
		row.Partitioned || row.RemoteVerified || row.RemoteVersionDigest != "" ||
		row.CorrectionSeq != 0 || row.CorrectionHead != "" ||
		row.VerifiedCorrectionHead != "" || row.PendingCorrectionDigest != "" ||
		len(row.SourceHeads) > 0 || row.RefreshCount != 0 {
		return fmt.Errorf("%w: initial branch registration must be unfenced and without prior correction state", errInvalidHostBranchInput)
	}

	normFloors := normalizeHostClaimFloors(row.ClaimRevisions, row.MinClaimRevisions)
	rawClaims, err := json.Marshal(row.ClaimRevisions)
	if err != nil {
		return err
	}
	rawFloors, err := json.Marshal(normFloors)
	if err != nil {
		return err
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var exists int
		err := tx.QueryRowContext(ctx,
			`SELECT 1 FROM branch_bindings WHERE tenant=? AND scope=? AND branch_id=?`,
			row.Tenant, row.Scope, row.BranchID,
		).Scan(&exists)
		if err == nil {
			return fmt.Errorf("%w: %s/%s/%s", errBranchAlreadyRegistered, row.Tenant, row.Scope, row.BranchID)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		_, err = tx.ExecContext(ctx, `
INSERT INTO branch_bindings(
	tenant, scope, branch_id, room, observed_gen, advisory_gen, policy_revision,
	decision_id, advice_pin, claim_revisions_json, min_claim_revisions_json,
	fenced, fenced_gen, fenced_reason, partitioned, remote_verified, remote_version_digest,
	correction_seq, correction_head, verified_correction_head, pending_correction_digest, source_heads_json, refresh_count
) VALUES(?,?,?,?,?,?,?,?,?,?,?,0,0,'',0,0,'',0,'','','','{}',0)`,
			row.Tenant, row.Scope, row.BranchID, row.Room, row.ObservedGen, row.AdvisoryGen, row.PolicyRevision,
			row.DecisionID, row.AdvicePin, string(rawClaims), string(rawFloors),
		)
		return err
	})
}

// InsertAudit appends an immutable decision audit entry.
func (s *HostCommitStore) InsertAudit(ctx context.Context, row HostAuditRow) error {
	rawClaims, err := json.Marshal(row.ClaimRevisions)
	if err != nil {
		return err
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
INSERT INTO decision_audit(
	audit_id, tenant, scope, branch_id, decision_id, slot_id,
	observed_gen, advisory_gen, policy_revision, advice_pin, support_digest,
	claim_revisions_json, historical
) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			row.AuditID, row.Tenant, row.Scope, row.BranchID, row.DecisionID, row.SlotID,
			row.ObservedGen, row.AdvisoryGen, row.PolicyRevision, row.AdvicePin, row.SupportDigest,
			string(rawClaims), boolToInt(row.Historical),
		)
		return err
	})
}

// CommitCorrectionAtomic synchronously fences affected branches in (tenant, scope)
// and inserts the durable Eventum notification intent in ONE SQLite transaction.
// It NEVER claims instantaneous cross-host invalidation during a partition.
func (s *HostCommitStore) CommitCorrectionAtomic(
	ctx context.Context,
	intent HostNotifyIntentRow,
	affectedClaims []string,
	fenceReason string,
	remotePartitioned bool,
) (fencedBranches []string, untouchedBranches []string, err error) {
	if strings.TrimSpace(intent.IntentID) == "" || strings.TrimSpace(intent.Tenant) == "" ||
		strings.TrimSpace(intent.Scope) == "" || strings.TrimSpace(intent.SourceClaimID) == "" {
		return nil, nil, fmt.Errorf("%w: intent_id, tenant, scope, and source_claim_id are required", errInvalidHostBranchInput)
	}
	if intent.CurrentRevision == 0 || intent.CurrentRevision <= intent.PriorRevision {
		return nil, nil, fmt.Errorf("%w: current_revision %d must exceed prior_revision %d", errInvalidHostBranchInput, intent.CurrentRevision, intent.PriorRevision)
	}
	if !isLowerHex64Str(intent.EvidenceDigest) {
		return nil, nil, fmt.Errorf("%w: evidence_digest must be lowercase 64-hex", errInvalidHostBranchInput)
	}
	affectedSet := map[string]bool{intent.SourceClaimID: true}
	for _, cid := range affectedClaims {
		affectedSet[cid] = true
	}
	err = s.withTx(ctx, func(tx *sql.Tx) error {
		rows, qErr := tx.QueryContext(ctx, `
SELECT tenant, scope, branch_id, advisory_gen, claim_revisions_json, min_claim_revisions_json,
       correction_seq, correction_head, source_heads_json
FROM branch_bindings ORDER BY tenant, scope, branch_id`)
		if qErr != nil {
			return qErr
		}
		type cand struct {
			tenant, scope, branchID string
			advGen                  uint64
			claims                  map[string]uint64
			minClaims               map[string]uint64
			corrSeq                 uint64
			corrHead                string
			sourceHeads             map[string]HostSourceHead
		}
		var all []cand
		for rows.Next() {
			var c cand
			var rawClaims, rawFloors, rawHeads string
			if err := rows.Scan(&c.tenant, &c.scope, &c.branchID, &c.advGen, &rawClaims, &rawFloors, &c.corrSeq, &c.corrHead, &rawHeads); err != nil {
				_ = rows.Close()
				return err
			}
			if err := json.Unmarshal([]byte(rawClaims), &c.claims); err != nil {
				_ = rows.Close()
				return err
			}
			if strings.TrimSpace(rawFloors) != "" {
				if err := json.Unmarshal([]byte(rawFloors), &c.minClaims); err != nil {
					_ = rows.Close()
					return err
				}
			}
			if strings.TrimSpace(rawHeads) != "" {
				if err := json.Unmarshal([]byte(rawHeads), &c.sourceHeads); err != nil {
					_ = rows.Close()
					return err
				}
			}
			all = append(all, c)
		}
		_ = rows.Close()

		for _, c := range all {
			if c.tenant != intent.Tenant || c.scope != intent.Scope {
				untouchedBranches = append(untouchedBranches, c.branchID)
				continue
			}
			hit := false
			for cid := range c.claims {
				if affectedSet[cid] {
					hit = true
					break
				}
			}
			if !hit {
				untouchedBranches = append(untouchedBranches, c.branchID)
				continue
			}
			normFloors := normalizeHostClaimFloors(c.claims, c.minClaims)
			if c.sourceHeads == nil {
				c.sourceHeads = make(map[string]HostSourceHead)
			}
			if prevSH, hasPrev := c.sourceHeads[intent.SourceClaimID]; hasPrev {
				if intent.CurrentRevision < prevSH.Revision {
					return fmt.Errorf("%w: source %q revision %d below prior %d", errClaimRevisionRollback, intent.SourceClaimID, intent.CurrentRevision, prevSH.Revision)
				}
				if intent.CurrentRevision == prevSH.Revision && intent.EvidenceDigest != prevSH.EvidenceDigest {
					return fmt.Errorf("%w: conflicting digest for source %q at revision %d", errClaimRevisionRollback, intent.SourceClaimID, intent.CurrentRevision)
				}
			}
			if floor, tracked := normFloors[intent.SourceClaimID]; tracked {
				if intent.CurrentRevision < floor {
					return fmt.Errorf("%w: source %q revision %d below floor %d", errClaimRevisionRollback, intent.SourceClaimID, intent.CurrentRevision, floor)
				}
				if intent.CurrentRevision > floor {
					normFloors[intent.SourceClaimID] = intent.CurrentRevision
				}
			}
			srcPart := remotePartitioned
			if prevSH, hasPrev := c.sourceHeads[intent.SourceClaimID]; hasPrev && prevSH.Partitioned {
				srcPart = true
			}
			c.sourceHeads[intent.SourceClaimID] = HostSourceHead{
				SourceClaimID:  intent.SourceClaimID,
				Revision:       intent.CurrentRevision,
				EvidenceDigest: intent.EvidenceDigest,
				IntentID:       intent.IntentID,
				Partitioned:    srcPart,
			}
			nextSeq := c.corrSeq + 1
			nextHead := computeHostCorrectionHead(c.corrHead, nextSeq, c.tenant, c.scope, c.branchID, intent, remotePartitioned)
			rawFloors, err := json.Marshal(normFloors)
			if err != nil {
				return err
			}
			rawHeads, err := json.Marshal(c.sourceHeads)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE branch_bindings
SET fenced = 1,
    fenced_gen = MAX(fenced_gen, advisory_gen),
    fenced_reason = ?,
    min_claim_revisions_json = ?,
    partitioned = CASE WHEN ? = 1 THEN 1 ELSE partitioned END,
    remote_verified = 0,
    remote_version_digest = '',
    correction_seq = ?,
    correction_head = ?,
    verified_correction_head = '',
    pending_correction_digest = ?,
    source_heads_json = ?
WHERE tenant = ? AND scope = ? AND branch_id = ?`,
				fenceReason, string(rawFloors), boolToInt(remotePartitioned),
				nextSeq, nextHead, intent.EvidenceDigest, string(rawHeads),
				c.tenant, c.scope, c.branchID,
			); err != nil {
				return err
			}
			// Mark prior audits historical without mutating pinned decision/support fields.
			if _, err := tx.ExecContext(ctx, `
UPDATE decision_audit SET historical = 1
WHERE tenant = ? AND scope = ? AND branch_id = ?`,
				c.tenant, c.scope, c.branchID,
			); err != nil {
				return err
			}
			fencedBranches = append(fencedBranches, c.branchID)
		}

		_, err := tx.ExecContext(ctx, `
INSERT INTO notify_intents(
	intent_id, tenant, scope, source_claim_id, prior_revision, current_revision,
	evidence_digest, eventum_event_id, occurred_at_utc, delivered, acknowledged, attempts
) VALUES(?,?,?,?,?,?,?,?,?,0,0,0)`,
			intent.IntentID, intent.Tenant, intent.Scope, intent.SourceClaimID,
			intent.PriorRevision, intent.CurrentRevision, intent.EvidenceDigest,
			intent.EventumEventID, intent.OccurredAtUTC,
		)
		return err
	})
	slices.Sort(fencedBranches)
	slices.Sort(untouchedBranches)
	return fencedBranches, untouchedBranches, err
}

// ReapproveBranch clears the synchronous fence on a branch after verified
// rebuild, enforcing monotonic generations, normalized claim-revision floors
// across all registered claims, and binding verified proofs to the current
// correction head inside the SQLite transaction.
func (s *HostCommitStore) ReapproveBranch(
	ctx context.Context,
	tenant, scope, branchID string,
	obsGen, advGen uint64,
	decisionID, advicePin string,
	claims map[string]uint64,
	expectedCorrectionHead string,
	remoteVerified bool,
	remoteDigest string,
) error {
	if !isLowerHex64Str(advicePin) {
		return fmt.Errorf("%w: advice_pin must be lowercase 64-hex", errInvalidHostBranchInput)
	}
	if len(claims) == 0 {
		return fmt.Errorf("%w: reapproval claim_revisions must be non-empty", errInvalidHostBranchInput)
	}
	for cid, rev := range claims {
		if strings.TrimSpace(cid) == "" || rev == 0 {
			return fmt.Errorf("%w: reapproval claim %q revision must be >= 1", errInvalidHostBranchInput, cid)
		}
	}
	rawClaims, err := json.Marshal(claims)
	if err != nil {
		return err
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var curObs, curAdv, fencedGen uint64
		var partitioned int
		var curClaimsRaw, curFloorsRaw, curHead, pendingDig, curHeadsRaw string
		if err := tx.QueryRowContext(ctx, `
SELECT observed_gen, advisory_gen, fenced_gen, partitioned,
       claim_revisions_json, min_claim_revisions_json, correction_head, pending_correction_digest, source_heads_json
FROM branch_bindings WHERE tenant=? AND scope=? AND branch_id=?`,
			tenant, scope, branchID,
		).Scan(&curObs, &curAdv, &fencedGen, &partitioned, &curClaimsRaw, &curFloorsRaw, &curHead, &pendingDig, &curHeadsRaw); err != nil {
			return err
		}
		var curClaims, curFloors map[string]uint64
		if err := json.Unmarshal([]byte(curClaimsRaw), &curClaims); err != nil {
			return err
		}
		if strings.TrimSpace(curFloorsRaw) != "" {
			if err := json.Unmarshal([]byte(curFloorsRaw), &curFloors); err != nil {
				return err
			}
		}
		var srcHeads map[string]HostSourceHead
		if strings.TrimSpace(curHeadsRaw) != "" {
			if err := json.Unmarshal([]byte(curHeadsRaw), &srcHeads); err != nil {
				return err
			}
		}

		// Bind reapproval and verified remote proof to the exact current correction head.
		if curHead != "" {
			if expectedCorrectionHead != curHead {
				if partitioned == 1 {
					return fmt.Errorf("%w: stale correction head %q (current %q)", errBranchPartitioned, expectedCorrectionHead, curHead)
				}
				return fmt.Errorf("%w: stale correction head %q (current %q)", errBranchFenced, expectedCorrectionHead, curHead)
			}
		} else if expectedCorrectionHead != "" {
			return fmt.Errorf("%w: unexpected correction head %q", errBranchFenced, expectedCorrectionHead)
		}

		if partitioned == 1 {
			if !remoteVerified || !isLowerHex64Str(remoteDigest) {
				return errBranchPartitioned
			}
			var partHeads []HostSourceHead
			for _, sh := range srcHeads {
				if sh.Partitioned {
					partHeads = append(partHeads, sh)
				}
			}
			if curHead == "" || len(partHeads) == 0 {
				return fmt.Errorf("%w: missing bound source correction head", errBranchPartitioned)
			}
			if len(partHeads) == 1 {
				sh := partHeads[0]
				if remoteDigest != sh.EvidenceDigest {
					return fmt.Errorf("%w: stale remote digest %s for source %q rev %d (want %s)",
						errBranchPartitioned, remoteDigest, sh.SourceClaimID, sh.Revision, sh.EvidenceDigest)
				}
			} else if pendingDig == "" || remoteDigest != pendingDig {
				return fmt.Errorf("%w: remote digest %s does not match current pending correction digest %s", errBranchPartitioned, remoteDigest, pendingDig)
			}
		}
		if advGen <= curAdv || advGen <= fencedGen {
			return fmt.Errorf("%w: advisory_gen %d <= current %d / fenced %d", errBranchFenced, advGen, curAdv, fencedGen)
		}
		if obsGen < curObs {
			return fmt.Errorf("%w: observed_gen %d < current %d", errBranchFenced, obsGen, curObs)
		}

		// Enforce normalized floors across ALL registered claims plus current revisions.
		effectiveFloors := normalizeHostClaimFloors(curClaims, curFloors)
		for cid, sh := range srcHeads {
			if _, tracked := effectiveFloors[cid]; tracked && sh.Revision > effectiveFloors[cid] {
				effectiveFloors[cid] = sh.Revision
			}
		}
		floorKeys := make([]string, 0, len(effectiveFloors))
		for cid := range effectiveFloors {
			floorKeys = append(floorKeys, cid)
		}
		slices.Sort(floorKeys)
		for _, cid := range floorKeys {
			minRev := effectiveFloors[cid]
			gotRev, present := claims[cid]
			if !present || gotRev < minRev {
				return fmt.Errorf("%w: claim %q rev=%d present=%v below floor %d", errClaimRevisionRollback, cid, gotRev, present, minRev)
			}
		}
		nextFloors := normalizeHostClaimFloors(claims, effectiveFloors)
		rawFloors, err := json.Marshal(nextFloors)
		if err != nil {
			return err
		}
		for sid, sh := range srcHeads {
			sh.Partitioned = false
			srcHeads[sid] = sh
		}
		if srcHeads == nil {
			srcHeads = map[string]HostSourceHead{}
		}
		rawHeads, err := json.Marshal(srcHeads)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
UPDATE branch_bindings
SET observed_gen=?, advisory_gen=?, decision_id=?, advice_pin=?, claim_revisions_json=?,
    min_claim_revisions_json=?, fenced=0, fenced_reason='', partitioned=0,
    remote_verified=CASE WHEN ?=1 THEN 1 ELSE remote_verified END,
    remote_version_digest=CASE WHEN ?<>'' THEN ? ELSE remote_version_digest END,
    verified_correction_head=?,
    pending_correction_digest='',
    source_heads_json=?,
    refresh_count=refresh_count+1
WHERE tenant=? AND scope=? AND branch_id=?`,
			obsGen, advGen, decisionID, advicePin, string(rawClaims),
			string(rawFloors), boolToInt(remoteVerified), remoteDigest, remoteDigest,
			curHead, string(rawHeads),
			tenant, scope, branchID,
		)
		return err
	})
}

// SetLiveGrant sets the host's authoritative live grant decision for grantKey.
func (s *HostCommitStore) SetLiveGrant(ctx context.Context, grantKey string, allowed bool, reason string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
INSERT INTO live_grants(grant_key, allowed, reason) VALUES(?,?,?)
ON CONFLICT(grant_key) DO UPDATE SET allowed=excluded.allowed, reason=excluded.reason`,
			grantKey, boolToInt(allowed), reason,
		)
		return err
	})
}

// CheckLiveGrant evaluates live host authorization fail-closed.
func (s *HostCommitStore) CheckLiveGrant(ctx context.Context, grantKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("host commit store closed")
	}
	var allowed int
	var reason string
	err := s.db.QueryRowContext(ctx, `SELECT allowed, reason FROM live_grants WHERE grant_key=?`, grantKey).Scan(&allowed, &reason)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: missing live grant %q", errGrantDenied, grantKey)
	}
	if err != nil {
		return err
	}
	if allowed == 0 {
		return fmt.Errorf("%w: %s", errGrantDenied, reason)
	}
	return nil
}

// ReserveSlot records an emitted or refused slot, refusing any attempt to reuse
// or overwrite a conflict_key held by an unresolved uncertain slot.
func (s *HostCommitStore) ReserveSlot(ctx context.Context, row HostSlotRow) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if row.Status != "refused" {
			var existingSlot string
			err := tx.QueryRowContext(ctx, `
SELECT slot_id FROM slot_reservations
WHERE conflict_key = ? AND status IN ('emitted', 'uncertain_held') AND slot_id <> ?`,
				row.ConflictKey, row.SlotID,
			).Scan(&existingSlot)
			if err == nil {
				return fmt.Errorf("%w: conflict_key %q held by %s", errSlotReservationConflict, row.ConflictKey, existingSlot)
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, `
INSERT INTO slot_reservations(
	slot_id, decision_id, action_id, scope, branch_id, task_name, task_gen,
	status, receipt_ref, cost_units, conflict_key, refusal_cause
) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
			row.SlotID, row.DecisionID, row.ActionID, row.Scope, row.BranchID,
			row.TaskName, row.TaskGen, row.Status, row.ReceiptRef, row.CostUnits,
			row.ConflictKey, row.RefusalCause,
		)
		return err
	})
}

// SettleSlot transitions an existing slot strictly under its original slot_id
// without touching any other decision or slot.
func (s *HostCommitStore) SettleSlot(ctx context.Context, slotID, receiptRef string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `
UPDATE slot_reservations SET status='settled', receipt_ref=?
WHERE slot_id=? AND status IN ('emitted', 'uncertain_held')`,
			receiptRef, slotID,
		)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n != 1 {
			return fmt.Errorf("slot %q not settleable (rows=%d)", slotID, n)
		}
		return nil
	})
}

// MarkIntentState updates durable Eventum notification delivery/ack state.
func (s *HostCommitStore) MarkIntentState(ctx context.Context, intentID string, delivered, acked bool) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
UPDATE notify_intents
SET delivered = MAX(delivered, ?),
    acknowledged = MAX(acknowledged, ?),
    attempts = attempts + 1
WHERE intent_id = ?`,
			boolToInt(delivered), boolToInt(acked), intentID,
		)
		return err
	})
}

// PendingIntents returns all unacknowledged durable notification intents.
func (s *HostCommitStore) PendingIntents(ctx context.Context) ([]HostNotifyIntentRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
SELECT intent_id, tenant, scope, source_claim_id, prior_revision, current_revision,
       evidence_digest, eventum_event_id, occurred_at_utc, delivered, acknowledged, attempts
FROM notify_intents WHERE acknowledged = 0 ORDER BY intent_id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []HostNotifyIntentRow
	for rows.Next() {
		var r HostNotifyIntentRow
		var del, ack int
		if err := rows.Scan(&r.IntentID, &r.Tenant, &r.Scope, &r.SourceClaimID,
			&r.PriorRevision, &r.CurrentRevision, &r.EvidenceDigest, &r.EventumEventID,
			&r.OccurredAtUTC, &del, &ack, &r.Attempts); err != nil {
			return nil, err
		}
		r.Delivered = del != 0
		r.Acknowledged = ack != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

// LoadBranch returns one persisted branch row.
func (s *HostCommitStore) LoadBranch(ctx context.Context, tenant, scope, branchID string) (HostBranchRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var r HostBranchRow
	var raw, rawFloors, rawHeads string
	var fenced, part, rver int
	err := s.db.QueryRowContext(ctx, `
SELECT tenant, scope, branch_id, room, observed_gen, advisory_gen, policy_revision,
       decision_id, advice_pin, claim_revisions_json, min_claim_revisions_json,
       fenced, fenced_gen, fenced_reason, partitioned, remote_verified, remote_version_digest,
       correction_seq, correction_head, verified_correction_head, pending_correction_digest, source_heads_json, refresh_count
FROM branch_bindings WHERE tenant=? AND scope=? AND branch_id=?`,
		tenant, scope, branchID,
	).Scan(&r.Tenant, &r.Scope, &r.BranchID, &r.Room, &r.ObservedGen, &r.AdvisoryGen,
		&r.PolicyRevision, &r.DecisionID, &r.AdvicePin, &raw, &rawFloors, &fenced, &r.FencedGen,
		&r.FencedReason, &part, &rver, &r.RemoteVersionDigest,
		&r.CorrectionSeq, &r.CorrectionHead, &r.VerifiedCorrectionHead, &r.PendingCorrectionDigest, &rawHeads, &r.RefreshCount)
	if err != nil {
		return HostBranchRow{}, err
	}
	if err := json.Unmarshal([]byte(raw), &r.ClaimRevisions); err != nil {
		return HostBranchRow{}, err
	}
	if strings.TrimSpace(rawFloors) != "" {
		if err := json.Unmarshal([]byte(rawFloors), &r.MinClaimRevisions); err != nil {
			return HostBranchRow{}, err
		}
	}
	r.MinClaimRevisions = normalizeHostClaimFloors(r.ClaimRevisions, r.MinClaimRevisions)
	if strings.TrimSpace(rawHeads) != "" {
		if err := json.Unmarshal([]byte(rawHeads), &r.SourceHeads); err != nil {
			return HostBranchRow{}, err
		}
	}
	for cid, sh := range r.SourceHeads {
		if _, tracked := r.MinClaimRevisions[cid]; tracked && sh.Revision > r.MinClaimRevisions[cid] {
			r.MinClaimRevisions[cid] = sh.Revision
		}
	}
	r.Fenced = fenced != 0
	r.Partitioned = part != 0
	r.RemoteVerified = rver != 0
	return r, nil
}

// ListAudits returns all persisted historical decision audit entries.
func (s *HostCommitStore) ListAudits(ctx context.Context) ([]HostAuditRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
SELECT audit_id, tenant, scope, branch_id, decision_id, slot_id,
       observed_gen, advisory_gen, policy_revision, advice_pin, support_digest,
       claim_revisions_json, historical
FROM decision_audit ORDER BY audit_id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []HostAuditRow
	for rows.Next() {
		var r HostAuditRow
		var raw string
		var hist int
		if err := rows.Scan(&r.AuditID, &r.Tenant, &r.Scope, &r.BranchID, &r.DecisionID,
			&r.SlotID, &r.ObservedGen, &r.AdvisoryGen, &r.PolicyRevision, &r.AdvicePin,
			&r.SupportDigest, &raw, &hist); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &r.ClaimRevisions); err != nil {
			return nil, err
		}
		r.ClaimRevisions = maps.Clone(r.ClaimRevisions)
		r.Historical = hist != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListSlots returns all persisted slot reservations ordered by slot_id.
func (s *HostCommitStore) ListSlots(ctx context.Context) ([]HostSlotRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `
SELECT slot_id, decision_id, action_id, scope, branch_id, task_name, task_gen,
       status, receipt_ref, cost_units, conflict_key, refusal_cause
FROM slot_reservations ORDER BY slot_id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []HostSlotRow
	for rows.Next() {
		var r HostSlotRow
		if err := rows.Scan(&r.SlotID, &r.DecisionID, &r.ActionID, &r.Scope, &r.BranchID,
			&r.TaskName, &r.TaskGen, &r.Status, &r.ReceiptRef, &r.CostUnits,
			&r.ConflictKey, &r.RefusalCause); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func normalizeHostClaimFloors(current, floors map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(current)+len(floors))
	for cid, rev := range floors {
		if rev > out[cid] {
			out[cid] = rev
		}
	}
	for cid, rev := range current {
		if rev > out[cid] {
			out[cid] = rev
		}
	}
	return out
}

func isLowerHex64Str(s string) bool {
	if len(s) != 64 {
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

func computeHostCorrectionHead(prevHead string, seq uint64, tenant, scope, branchID string, intent HostNotifyIntentRow, remotePartitioned bool) string {
	payload := struct {
		Schema            string `json:"schema"`
		PrevHead          string `json:"prev_head"`
		CorrectionSeq     uint64 `json:"correction_seq"`
		Tenant            string `json:"tenant"`
		Scope             string `json:"scope"`
		BranchID          string `json:"branch_id"`
		IntentID          string `json:"intent_id"`
		SourceClaimID     string `json:"source_claim_id"`
		PriorRevision     uint64 `json:"prior_revision"`
		CurrentRevision   uint64 `json:"current_revision"`
		EvidenceDigest    string `json:"evidence_digest"`
		RemotePartitioned bool   `json:"remote_partitioned"`
	}{
		Schema:            "nectere/host-correction-head/v1",
		PrevHead:          prevHead,
		CorrectionSeq:     seq,
		Tenant:            tenant,
		Scope:             scope,
		BranchID:          branchID,
		IntentID:          intent.IntentID,
		SourceClaimID:     intent.SourceClaimID,
		PriorRevision:     intent.PriorRevision,
		CurrentRevision:   intent.CurrentRevision,
		EvidenceDigest:    intent.EvidenceDigest,
		RemotePartitioned: remotePartitioned,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
