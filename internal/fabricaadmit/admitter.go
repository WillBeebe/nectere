// Package fabricaadmit pairs a durable cross-process Fabrica scheduler store
// with a signed, hash-chained Nexum chargeledger budget record and fail-closed
// Nexum TaskLease binding for Nectere lease workers and Comlink peers.
package fabricaadmit

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// InventoryEnv points to the operator's absolute Fabrica inventory JSON file.
	InventoryEnv = "NECTERE_FABRICA_INVENTORY"
	// StateEnv optionally overrides the shared durable state file path so multiple
	// harnesses on the same host coordinate via one locked Fabrica inventory.
	StateEnv = "NECTERE_FABRICA_STATE"

	LedgerSchema         = "nectere/fabrica-admit/v1"
	chargeNetworkDomain  = "nectere/fabrica/network/v1"
	chargeResourceDomain = "nectere/fabrica/resource/v1"
	requestIDDomain      = "nectere/fabrica/request/v1"
	rootScopeName        = "fabrica-host"
	maxLedgerBytes       = 64 << 20
	maxKeyBytes          = 256
)

var (
	ErrBudgetUnfunded  = errors.New("fabricaadmit: priced reservation requires positive inventory total_budget")
	ErrBindingMismatch = errors.New("fabricaadmit: reservation does not match Nexum task lease binding")
	ErrCorruptLedger   = errors.New("fabricaadmit: corrupt or tampered budget ledger")
)

// LeaseRef identifies the signed Nexum task lease (and optional Comlink
// agreement protocol ID) bound to a Fabrica reservation.
type LeaseRef struct {
	GoalID      string `json:"goal_id"`
	TaskID      string `json:"task_id"`
	ProtocolID  string `json:"protocol_id"`
	Generation  uint64 `json:"generation"`
	WorkerID    string `json:"worker_id"`
	GrantDigest string `json:"grant_digest"`
	AgreementID string `json:"agreement_id,omitempty"`
}

func (r LeaseRef) validate() error {
	if r.GoalID == "" || r.TaskID == "" || r.ProtocolID == "" || r.Generation == 0 || r.WorkerID == "" || r.GrantDigest == "" {
		return errors.New("fabricaadmit: incomplete Nexum lease binding")
	}
	return nil
}

// RequestIDForLease computes a deterministic request ID for a single Nexum
// task-lease attempt so exact retries are idempotent and altered terms conflict.
func RequestIDForLease(ref LeaseRef) string {
	return nex.Hash(struct {
		Domain string   `json:"domain"`
		Ref    LeaseRef `json:"ref"`
	}{requestIDDomain, ref})
}

// LeaseBinding persists the link between a Fabrica reservation, its monotonic
// fence token, the Nexum lease, any transient systemd unit, and the companion
// chargeledger reservation reference.
type LeaseBinding struct {
	ReservationID  string                    `json:"reservation_id"`
	FenceToken     uint64                    `json:"fence_token"`
	RequestID      string                    `json:"request_id"`
	GrantsSHA256   string                    `json:"grants_sha256,omitempty"`
	Lease          LeaseRef                  `json:"lease"`
	Profile        string                    `json:"profile,omitempty"`
	RunID          string                    `json:"run_id,omitempty"`
	NodeID         string                    `json:"node_id,omitempty"`
	Unit           string                    `json:"unit,omitempty"`
	VisibleDevices []int64                   `json:"visible_devices,omitempty"`
	Before         fabrica.MachineStatus     `json:"before"`
	During         fabrica.MachineStatus     `json:"during"`
	BudgetRefID    string                    `json:"budget_ref_id,omitempty"`
	BudgetSeq      uint64                    `json:"budget_seq,omitempty"`
	BudgetReserved uint64                    `json:"budget_reserved,omitempty"`
	BudgetSettled  bool                      `json:"budget_settled,omitempty"`
	Status         fabrica.ReservationStatus `json:"status"`
}

// ReserveInput describes a compute admission request. Exactly one of Spec or
// Request must be provided.
type ReserveInput struct {
	Owner           string
	Profile         string
	RunID           string
	NodeID          string
	Lease           LeaseRef
	Spec            *leaseworker.Spec
	TTL             time.Duration
	Request         *fabrica.ReserveRequest
	Priority        int64
	Preemptible     bool
	MaxBudget       int64
	AllowedMachines []string
	RequiredLabels  map[string]string
	AllowPreemption bool
	AllocateUnit    bool
}

// Grant is returned when a reservation and its Nexum budget hold commit.
type Grant struct {
	Reservation    fabrica.Reservation               `json:"reservation"`
	Binding        LeaseBinding                      `json:"binding"`
	RuntimeGrant   leaseworker.RuntimeGrant          `json:"-"`
	Preempted      []fabrica.Reservation             `json:"preempted,omitempty"`
	BudgetReceipts []chargeledger.SignedScopeReceipt `json:"budget_receipts,omitempty"`
}

// Transcript captures verifiable before/during/after capacity and signed budget
// settlement evidence for a released or terminal reservation.
type Transcript struct {
	Reservation    fabrica.Reservation               `json:"reservation"`
	Binding        LeaseBinding                      `json:"binding"`
	After          fabrica.MachineStatus             `json:"after"`
	BudgetReceipts []chargeledger.SignedScopeReceipt `json:"budget_receipts,omitempty"`
	Digest         string                            `json:"digest"`
}

// ReconcileResult reports how startup crash recovery handled persisted active grants.
type ReconcileResult struct {
	Expired  []string `json:"expired,omitempty"`
	Released []string `json:"released,omitempty"`
	Retained []string `json:"retained,omitempty"`
}

type persistedLedger struct {
	Schema       string                            `json:"schema"`
	SignerPubHex string                            `json:"signer_pub_hex"`
	RootScope    string                            `json:"root_scope"`
	RootMax      uint64                            `json:"root_max"`
	NetworkID    chargeledger.Hash                 `json:"network_id"`
	ResourceID   chargeledger.Hash                 `json:"resource_id"`
	ReceiptHead  chargeledger.Hash                 `json:"receipt_head"`
	StateRoot    chargeledger.Hash                 `json:"state_root"`
	Receipts     []chargeledger.SignedScopeReceipt `json:"receipts,omitempty"`
	Bindings     map[string]LeaseBinding           `json:"bindings,omitempty"`
}

// Admitter coordinates durable Fabrica reservations alongside a signed Nexum
// chargeledger across goroutines and processes on the same host.
type Admitter struct {
	mu            sync.Mutex
	statePath     string
	ledgerPath    string
	keyPath       string
	lockPath      string
	inventoryPath string
	store         *fabrica.Store
	signer        ed25519.PrivateKey
	signerPub     ed25519.PublicKey
	signerPubHex  string
}

// Open initializes or reloads a durable Admitter backed by statePath and initial.
func Open(statePath string, initial fabrica.Inventory, opts ...fabrica.Option) (*Admitter, error) {
	clean := filepath.Clean(strings.TrimSpace(statePath))
	if clean == "." || clean == "" || strings.IndexByte(statePath, 0) >= 0 {
		return nil, fmt.Errorf("%w: invalid fabrica state path %q", fabrica.ErrInvalidInventory, statePath)
	}
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, err
	}
	a := &Admitter{
		statePath:  clean,
		ledgerPath: clean + ".nexum.json",
		keyPath:    clean + ".key",
		lockPath:   clean + ".admit.lock",
	}
	err := a.withLock(func() error {
		key, err := loadOrCreateSigner(a.keyPath)
		if err != nil {
			return err
		}
		a.signer = key
		a.signerPub = key.Public().(ed25519.PublicKey)
		a.signerPubHex = hex.EncodeToString(a.signerPub)

		st, err := fabrica.OpenStore(a.statePath, initial, opts...)
		if err != nil {
			return err
		}
		a.store = st

		if err := ensureRegularOrAbsent(a.ledgerPath); err != nil {
			return err
		}
		if _, statErr := os.Lstat(a.ledgerPath); errors.Is(statErr, os.ErrNotExist) {
			var inv fabrica.Inventory
			if err := st.Read(func(s *fabrica.Scheduler) error {
				inv = s.Inventory()
				return nil
			}); err != nil {
				return err
			}
			pl, err := a.newPersistedLedger(inv)
			if err != nil {
				return err
			}
			return writeJSONAtomic(a.ledgerPath, pl)
		} else if statErr != nil {
			return statErr
		}
		_, _, err = a.loadLedgerLocked()
		return err
	})
	if err != nil {
		return nil, err
	}
	return a, nil
}

// OpenFromEnv returns a configured Admitter when NECTERE_FABRICA_INVENTORY is
// set, or (nil, nil) when Fabrica admission is not enabled.
func OpenFromEnv(dataDir string) (*Admitter, error) {
	invFile := strings.TrimSpace(os.Getenv(InventoryEnv))
	if invFile == "" {
		return nil, nil
	}
	if !filepath.IsAbs(invFile) {
		return nil, fmt.Errorf("fabricaadmit: %s must be an absolute path", InventoryEnv)
	}
	resolvedInv, err := filepath.EvalSymlinks(invFile)
	if err != nil {
		return nil, fmt.Errorf("fabricaadmit: resolve %s: %w", InventoryEnv, err)
	}
	inv, err := fabrica.LoadInventoryFile(resolvedInv)
	if err != nil {
		return nil, fmt.Errorf("fabricaadmit: load %s: %w", InventoryEnv, err)
	}
	statePath := strings.TrimSpace(os.Getenv(StateEnv))
	if statePath == "" {
		statePath = filepath.Join(dataDir, "fabrica", "state.json")
	} else if !filepath.IsAbs(statePath) {
		return nil, fmt.Errorf("fabricaadmit: %s must be an absolute path", StateEnv)
	}
	a, err := Open(statePath, inv)
	if err != nil {
		return nil, err
	}
	a.inventoryPath = resolvedInv
	return a, nil
}

func (a *Admitter) StatePath() string     { return a.statePath }
func (a *Admitter) InventoryPath() string { return a.inventoryPath }
func (a *Admitter) PublicKey() ed25519.PublicKey {
	return append(ed25519.PublicKey(nil), a.signerPub...)
}

// ReserveRequestFromSpec translates an operator-approved leaseworker.Spec into
// a Fabrica ReserveRequest (100 cpu_percent == 1000 cpu_milli, memory rounded up to MiB).
func ReserveRequestFromSpec(owner, requestID string, spec leaseworker.Spec, ttl time.Duration, priority int64, preemptible bool, maxBudget int64, allowedMachines []string, requiredLabels map[string]string) (fabrica.ReserveRequest, error) {
	if err := spec.Validate(); err != nil {
		return fabrica.ReserveRequest{}, err
	}
	if ttl <= 0 {
		return fabrica.ReserveRequest{}, fmt.Errorf("%w: ttl must be positive", fabrica.ErrInvalidRequest)
	}
	if int64(spec.CPUPercent) > math.MaxInt64/10 {
		return fabrica.ReserveRequest{}, fabrica.ErrOverflow
	}
	const mib = int64(1 << 20)
	if spec.MemoryBytes > math.MaxInt64-(mib-1) {
		return fabrica.ReserveRequest{}, fabrica.ErrOverflow
	}
	memMiB := (spec.MemoryBytes + mib - 1) / mib
	durSec := int64(ttl / time.Second)
	if ttl%time.Second != 0 {
		durSec++
	}
	var accels []fabrica.AcceleratorRequirement
	if len(spec.Accelerators) > 0 {
		accels = make([]fabrica.AcceleratorRequirement, len(spec.Accelerators))
		for i, a := range spec.Accelerators {
			accels[i] = fabrica.AcceleratorRequirement{
				Model:      a.Model,
				Count:      a.Count,
				MinVRAMMiB: a.MinVRAMMiB,
			}
		}
	}
	req := fabrica.ReserveRequest{
		RequestID:       requestID,
		Owner:           owner,
		CPUMilli:        int64(spec.CPUPercent) * 10,
		MemoryMiB:       memMiB,
		Accelerators:    accels,
		DurationSeconds: durSec,
		MaxBudget:       maxBudget,
		Priority:        priority,
		Preemptible:     preemptible,
		AllowedMachines: slices.Clone(allowedMachines),
		RequiredLabels:  cloneStrMap(requiredLabels),
	}
	if spec.WorkspaceScopes != nil {
		// Never drop a requested restriction when built with a capacity-only
		// release of Fabrica. An explicit empty list still means deny all.
		setter, ok := any(&req).(interface{ SetGrantsJSON([]byte) error })
		if !ok {
			return fabrica.ReserveRequest{}, fmt.Errorf("%w: workspace_scopes require Fabrica execution grants", fabrica.ErrInvalidRequest)
		}
		scopes := *spec.WorkspaceScopes
		if scopes == nil {
			scopes = []leaseworker.WorkspaceScope{}
		}
		raw, err := json.Marshal(struct {
			Workspace []leaseworker.WorkspaceScope `json:"workspace"`
		}{scopes})
		if err != nil {
			return fabrica.ReserveRequest{}, err
		}
		if err := setter.SetGrantsJSON(raw); err != nil {
			return fabrica.ReserveRequest{}, err
		}
		if digest, err := grantsDigest(req); err != nil || digest == "" {
			return fabrica.ReserveRequest{}, fmt.Errorf("%w: Fabrica did not retain verifiable workspace grants", fabrica.ErrInvalidRequest)
		}
	}
	return req, nil
}

// Reserve admits a Fabrica reservation bound to in.Lease, records a signed
// Nexum chargeledger hold when cost > 0, and persists both atomically under lock.
func (a *Admitter) Reserve(in ReserveInput) (Grant, error) {
	req, err := in.request()
	if err != nil {
		return Grant{}, err
	}

	var unit string
	if in.AllocateUnit {
		unit, err = leaseworker.NewUnitName()
		if err != nil {
			return Grant{}, err
		}
	}

	var out Grant
	err = a.withLock(func() error {
		pl, sl, err := a.loadLedgerLocked()
		if err != nil {
			return err
		}
		var (
			backup    fabrica.State
			emitted   []chargeledger.SignedScopeReceipt
			needWrite bool
		)
		uErr := a.store.Update(func(s *fabrica.Scheduler) error {
			backup = s.ExportState()
			if exp := s.Expire(); len(exp) > 0 {
				rec, sErr := settleTerminalLocked(pl, sl, exp, a.signer)
				if sErr != nil {
					return sErr
				}
				emitted = append(emitted, rec...)
				needWrite = true
			}
			beforeSnap := s.Snapshot()
			var (
				res     fabrica.Reservation
				victims []fabrica.Reservation
				rErr    error
			)
			if in.AllowPreemption {
				res, victims, rErr = s.ReserveWithPreemption(req)
			} else {
				res, rErr = s.Reserve(req)
			}
			if rErr != nil {
				return rErr
			}
			digest, err := admittedGrants(req, res)
			if err != nil {
				return err
			}
			if res.Replayed {
				b, err := pl.replayBinding(s, res, in.Lease)
				if err != nil {
					return err
				}
				out = Grant{
					Reservation:  res,
					Binding:      cloneBinding(b),
					RuntimeGrant: leaseworker.RuntimeGrant{Unit: b.Unit, VisibleDevices: slices.Clone(b.VisibleDevices)},
				}
				return nil
			}
			if len(victims) > 0 {
				rec, sErr := settleTerminalLocked(pl, sl, victims, a.signer)
				if sErr != nil {
					return sErr
				}
				emitted = append(emitted, rec...)
			}
			var (
				budgetRefID    string
				budgetReserved uint64
				budgetSeq      uint64
			)
			if res.Cost > 0 {
				if sl == nil {
					return ErrBudgetUnfunded
				}
				budgetRefID = fmt.Sprintf("%s:0", res.ID)
				budgetReserved = uint64(res.Cost)
				sr, lErr := sl.Reserve(pl.RootScope, budgetRefID, budgetReserved, a.signer)
				if lErr != nil {
					return lErr
				}
				emitted = append(emitted, sr)
			}
			beforeMS := findMachineStatus(beforeSnap, res.MachineID)
			duringMS := findMachineStatus(s.Snapshot(), res.MachineID)
			devs := collectVisibleDevices(res)
			b := LeaseBinding{
				ReservationID:  res.ID,
				FenceToken:     res.FenceToken,
				RequestID:      res.RequestID,
				GrantsSHA256:   digest,
				Lease:          in.Lease,
				Profile:        in.Profile,
				RunID:          in.RunID,
				NodeID:         in.NodeID,
				Unit:           unit,
				VisibleDevices: devs,
				Before:         beforeMS,
				During:         duringMS,
				BudgetRefID:    budgetRefID,
				BudgetSeq:      budgetSeq,
				BudgetReserved: budgetReserved,
				BudgetSettled:  budgetReserved == 0,
				Status:         res.Status,
			}
			if pl.Bindings == nil {
				pl.Bindings = make(map[string]LeaseBinding)
			}
			pl.Bindings[res.ID] = b
			needWrite = true
			out = Grant{
				Reservation:    res,
				Binding:        cloneBinding(b),
				RuntimeGrant:   leaseworker.RuntimeGrant{Unit: unit, VisibleDevices: slices.Clone(devs)},
				Preempted:      capacityVictims(victims),
				BudgetReceipts: emitted,
			}
			return nil
		})
		if uErr != nil {
			return uErr
		}
		if needWrite {
			if err := a.persistLedgerOrRollbackLocked(pl, sl, backup); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return Grant{}, err
	}
	return out, nil
}

// ReserveGroup admits all requests in inputs atomically under groupID and
// binds each member to its Nexum lease and signed chargeledger hold.
func (a *Admitter) ReserveGroup(groupID string, inputs []ReserveInput, opts fabrica.GroupOptions) ([]Grant, error) {
	if len(inputs) == 0 {
		return nil, fmt.Errorf("%w: empty group", fabrica.ErrInvalidRequest)
	}
	reqs := make([]fabrica.ReserveRequest, len(inputs))
	units := make([]string, len(inputs))
	for i, in := range inputs {
		req, err := in.request()
		if err != nil {
			return nil, fmt.Errorf("group[%d]: %w", i, err)
		}
		reqs[i] = req
		if in.AllocateUnit {
			u, err := leaseworker.NewUnitName()
			if err != nil {
				return nil, err
			}
			units[i] = u
		}
	}

	var out []Grant
	err := a.withLock(func() error {
		pl, sl, err := a.loadLedgerLocked()
		if err != nil {
			return err
		}
		var (
			backup    fabrica.State
			emitted   []chargeledger.SignedScopeReceipt
			needWrite bool
		)
		uErr := a.store.Update(func(s *fabrica.Scheduler) error {
			backup = s.ExportState()
			if exp := s.Expire(); len(exp) > 0 {
				rec, sErr := settleTerminalLocked(pl, sl, exp, a.signer)
				if sErr != nil {
					return sErr
				}
				emitted = append(emitted, rec...)
				needWrite = true
			}
			beforeSnap := s.Snapshot()
			granted, gErr := s.ReserveGroup(groupID, reqs, opts)
			if gErr != nil {
				return gErr
			}
			duringSnap := s.Snapshot()
			out = make([]Grant, len(granted))
			for i, res := range granted {
				digest, err := admittedGrants(reqs[i], res)
				if err != nil {
					return err
				}
				if res.Replayed {
					b, err := pl.replayBinding(s, res, inputs[i].Lease)
					if err != nil {
						return err
					}
					out[i] = Grant{
						Reservation:  res,
						Binding:      cloneBinding(b),
						RuntimeGrant: leaseworker.RuntimeGrant{Unit: b.Unit, VisibleDevices: slices.Clone(b.VisibleDevices)},
					}
					continue
				}
				var (
					budgetRefID    string
					budgetReserved uint64
				)
				if res.Cost > 0 {
					if sl == nil {
						return ErrBudgetUnfunded
					}
					budgetRefID = fmt.Sprintf("%s:0", res.ID)
					budgetReserved = uint64(res.Cost)
					sr, lErr := sl.Reserve(pl.RootScope, budgetRefID, budgetReserved, a.signer)
					if lErr != nil {
						return lErr
					}
					emitted = append(emitted, sr)
				}
				devs := collectVisibleDevices(res)
				b := LeaseBinding{
					ReservationID:  res.ID,
					FenceToken:     res.FenceToken,
					RequestID:      res.RequestID,
					GrantsSHA256:   digest,
					Lease:          inputs[i].Lease,
					Profile:        inputs[i].Profile,
					RunID:          inputs[i].RunID,
					NodeID:         inputs[i].NodeID,
					Unit:           units[i],
					VisibleDevices: devs,
					Before:         findMachineStatus(beforeSnap, res.MachineID),
					During:         findMachineStatus(duringSnap, res.MachineID),
					BudgetRefID:    budgetRefID,
					BudgetReserved: budgetReserved,
					BudgetSettled:  budgetReserved == 0,
					Status:         res.Status,
				}
				if pl.Bindings == nil {
					pl.Bindings = make(map[string]LeaseBinding)
				}
				pl.Bindings[res.ID] = b
				needWrite = true
				out[i] = Grant{
					Reservation:  res,
					Binding:      cloneBinding(b),
					RuntimeGrant: leaseworker.RuntimeGrant{Unit: units[i], VisibleDevices: slices.Clone(devs)},
				}
			}
			if len(out) > 0 && len(emitted) > 0 {
				out[0].BudgetReceipts = emitted
			}
			return nil
		})
		if uErr != nil {
			return uErr
		}
		if needWrite {
			return a.persistLedgerOrRollbackLocked(pl, sl, backup)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Extend lengthens an active fenced reservation and updates its Nexum
// chargeledger hold atomically.
func (a *Admitter) Extend(reservationID string, fenceToken uint64, ref LeaseRef, extra time.Duration) (Grant, error) {
	if err := ref.validate(); err != nil {
		return Grant{}, err
	}
	var out Grant
	err := a.withLock(func() error {
		pl, sl, err := a.loadLedgerLocked()
		if err != nil {
			return err
		}
		var (
			backup  fabrica.State
			emitted []chargeledger.SignedScopeReceipt
		)
		uErr := a.store.Update(func(s *fabrica.Scheduler) error {
			backup = s.ExportState()
			if exp := s.Expire(); len(exp) > 0 {
				rec, sErr := settleTerminalLocked(pl, sl, exp, a.signer)
				if sErr != nil {
					return sErr
				}
				emitted = append(emitted, rec...)
			}
			b, ok := pl.Bindings[reservationID]
			if !ok || b.Lease != ref || b.FenceToken != fenceToken {
				return ErrBindingMismatch
			}
			ext, eErr := s.ExtendFenced(reservationID, fenceToken, extra)
			if eErr != nil {
				return eErr
			}
			if !b.matches(ext) {
				return ErrBindingMismatch
			}
			newCost := uint64(ext.Cost)
			if newCost > b.BudgetReserved {
				if sl == nil {
					return ErrBudgetUnfunded
				}
				acct, exists := sl.ScopeBalance(pl.RootScope)
				if !exists || acct.Available+b.BudgetReserved < newCost {
					return chargeledger.ErrBudgetCapacity
				}
				if b.BudgetRefID != "" && !b.BudgetSettled {
					sr, lErr := sl.Release(b.BudgetRefID, a.signer)
					if lErr != nil {
						return lErr
					}
					emitted = append(emitted, sr)
				}
				b.BudgetSeq++
				b.BudgetRefID = fmt.Sprintf("%s:%d", ext.ID, b.BudgetSeq)
				b.BudgetReserved = newCost
				b.BudgetSettled = false
				sr, lErr := sl.Reserve(pl.RootScope, b.BudgetRefID, newCost, a.signer)
				if lErr != nil {
					return lErr
				}
				emitted = append(emitted, sr)
			}
			pl.Bindings[reservationID] = b
			out = Grant{
				Reservation:    ext,
				Binding:        cloneBinding(b),
				RuntimeGrant:   leaseworker.RuntimeGrant{Unit: b.Unit, VisibleDevices: slices.Clone(b.VisibleDevices)},
				BudgetReceipts: emitted,
			}
			return nil
		})
		if uErr != nil {
			return uErr
		}
		return a.persistLedgerOrRollbackLocked(pl, sl, backup)
	})
	if err != nil {
		return Grant{}, err
	}
	return out, nil
}

// Check verifies against the latest locked on-disk state that the reservation is
// still active, matches fenceToken, and matches ref.
func (a *Admitter) Check(reservationID string, fenceToken uint64, ref LeaseRef) error {
	if err := ref.validate(); err != nil {
		return err
	}
	return a.withLock(func() error {
		pl, _, err := a.loadLedgerLocked()
		if err != nil {
			return err
		}
		b, ok := pl.Bindings[reservationID]
		if !ok || b.Lease != ref || b.FenceToken != fenceToken {
			return ErrBindingMismatch
		}
		res, err := a.store.CheckCurrent(reservationID, fenceToken)
		if err != nil {
			return err
		}
		if !b.matches(res) {
			return ErrBindingMismatch
		}
		return nil
	})
}

// Release releases a fenced reservation at most once, settles its chargeledger
// budget hold to FinalCost, and returns a signed canonical Transcript.
func (a *Admitter) Release(reservationID string, fenceToken uint64, ref LeaseRef) (Transcript, error) {
	if err := ref.validate(); err != nil {
		return Transcript{}, err
	}
	var out Transcript
	err := a.withLock(func() error {
		pl, sl, err := a.loadLedgerLocked()
		if err != nil {
			return err
		}
		var (
			backup      fabrica.State
			emitted     []chargeledger.SignedScopeReceipt
			releaseErr  error
			needPersist bool
		)
		uErr := a.store.Update(func(s *fabrica.Scheduler) error {
			backup = s.ExportState()
			if exp := s.Expire(); len(exp) > 0 {
				rec, sErr := settleTerminalLocked(pl, sl, exp, a.signer)
				if sErr != nil {
					return sErr
				}
				emitted = append(emitted, rec...)
				needPersist = true
			}
			b, ok := pl.Bindings[reservationID]
			if !ok || b.Lease != ref || b.FenceToken != fenceToken {
				return ErrBindingMismatch
			}
			rel, rErr := s.ReleaseFenced(reservationID, fenceToken)
			if rErr != nil {
				releaseErr = rErr
				if needPersist {
					return nil
				}
				return rErr
			}
			rec, sErr := settleTerminalLocked(pl, sl, []fabrica.Reservation{rel}, a.signer)
			if sErr != nil {
				return sErr
			}
			emitted = append(emitted, rec...)
			needPersist = true
			out = buildTranscript(rel, cloneBinding(pl.Bindings[reservationID]), findMachineStatus(s.Snapshot(), rel.MachineID), emitted)
			return nil
		})
		if uErr != nil {
			return uErr
		}
		if needPersist {
			if err := a.persistLedgerOrRollbackLocked(pl, sl, backup); err != nil {
				return err
			}
		}
		return releaseErr
	})
	if err != nil {
		return Transcript{}, err
	}
	return out, nil
}

// Reconcile settles expired leases after a restart and inspects active
// reservations. A reservation is retained (fail-closed) if its unit is still
// active or its status is unknown, or if isLeaseActive reports true.
func (a *Admitter) Reconcile(ctx context.Context, isUnitAlive func(context.Context, string) (active, known bool), isLeaseActive func(LeaseBinding) bool) (ReconcileResult, error) {
	var res ReconcileResult
	err := a.withLock(func() error {
		pl, sl, err := a.loadLedgerLocked()
		if err != nil {
			return err
		}
		var (
			backup      fabrica.State
			needPersist bool
		)
		uErr := a.store.Update(func(s *fabrica.Scheduler) error {
			backup = s.ExportState()
			if exp := s.Expire(); len(exp) > 0 {
				if _, sErr := settleTerminalLocked(pl, sl, exp, a.signer); sErr != nil {
					return sErr
				}
				for _, r := range exp {
					res.Expired = append(res.Expired, r.ID)
				}
				needPersist = true
			}
			activeList := s.ListReservations(true)
			for _, ar := range activeList {
				b, ok := pl.Bindings[ar.ID]
				if !ok {
					res.Retained = append(res.Retained, ar.ID)
					continue
				}
				if isLeaseActive != nil && isLeaseActive(cloneBinding(b)) {
					res.Retained = append(res.Retained, ar.ID)
					continue
				}
				if b.Unit != "" {
					if isUnitAlive == nil {
						res.Retained = append(res.Retained, ar.ID)
						continue
					}
					alive, known := isUnitAlive(ctx, b.Unit)
					if alive || !known {
						res.Retained = append(res.Retained, ar.ID)
						continue
					}
				} else if isLeaseActive == nil {
					res.Retained = append(res.Retained, ar.ID)
					continue
				}
				rel, rErr := s.ReleaseFenced(ar.ID, ar.FenceToken)
				if rErr != nil {
					res.Retained = append(res.Retained, ar.ID)
					continue
				}
				if _, sErr := settleTerminalLocked(pl, sl, []fabrica.Reservation{rel}, a.signer); sErr != nil {
					return sErr
				}
				res.Released = append(res.Released, ar.ID)
				needPersist = true
			}
			return nil
		})
		if uErr != nil {
			return uErr
		}
		if needPersist {
			return a.persistLedgerOrRollbackLocked(pl, sl, backup)
		}
		return nil
	})
	return res, err
}

func (a *Admitter) UpsertMachine(m fabrica.Machine) error {
	return a.withLock(func() error { return a.store.UpsertMachine(m) })
}

func (a *Admitter) RemoveMachine(id string) error {
	return a.withLock(func() error { return a.store.RemoveMachine(id) })
}

func (a *Admitter) SetCordoned(id string, cordoned bool) error {
	return a.withLock(func() error { return a.store.SetCordoned(id, cordoned) })
}

func (a *Admitter) Snapshot() (fabrica.Snapshot, error) {
	var snap fabrica.Snapshot
	err := a.withLock(func() error {
		var sErr error
		snap, sErr = a.store.Snapshot()
		for i, ms := range snap.Machines {
			snap.Machines[i] = capacityStatus(ms)
		}
		return sErr
	})
	return snap, err
}

// Get returns a copy of reservationID after sweeping expired leases.
func (a *Admitter) Get(reservationID string) (fabrica.Reservation, bool, error) {
	var (
		res fabrica.Reservation
		ok  bool
	)
	err := a.withLock(func() error {
		return a.store.Read(func(s *fabrica.Scheduler) error {
			res, ok = s.Get(reservationID)
			return nil
		})
	})
	return res, ok, err
}

// BudgetSnapshot returns the verified Nexum chargeledger snapshot (or nil if
// the inventory has no configured total_budget).
func (a *Admitter) BudgetSnapshot() (*chargeledger.ScopeSnapshot, error) {
	var out *chargeledger.ScopeSnapshot
	err := a.withLock(func() error {
		_, sl, err := a.loadLedgerLocked()
		if err != nil {
			return err
		}
		if sl != nil {
			s := sl.Snapshot()
			out = &s
		}
		return nil
	})
	return out, err
}

// Report emits a Legatus-compatible agent-report/v1 summary of current state.
func (a *Admitter) Report() (fabrica.Report, error) {
	snap, err := a.Snapshot()
	if err != nil {
		return fabrica.Report{}, err
	}
	budget, err := a.BudgetSnapshot()
	if err != nil {
		return fabrica.Report{}, err
	}
	summary := fmt.Sprintf("Fabrica host inventory: %d machine(s), %d active reservation(s), %d/%d cpu_milli used.",
		len(snap.Machines), snap.ActiveReservations, snap.UsedCPUMilli, snap.TotalCPUMilli)
	result := map[string]any{"snapshot": snap}
	if budget != nil {
		result["budget_ledger"] = budget
	}
	return fabrica.NewReport(fabrica.ReportStatusOK, summary, result), nil
}

func (a *Admitter) newPersistedLedger(inv fabrica.Inventory) (*persistedLedger, error) {
	pl := &persistedLedger{
		Schema:       LedgerSchema,
		SignerPubHex: a.signerPubHex,
		RootScope:    rootScopeName,
		NetworkID:    chargeledger.ChargeDigest(chargeNetworkDomain, []byte(a.statePath)),
		ResourceID:   chargeledger.ChargeDigest(chargeResourceDomain, []byte("compute-credits")),
		Bindings:     make(map[string]LeaseBinding),
	}
	if inv.TotalBudget > 0 {
		if uint64(inv.TotalBudget) > chargeledger.MaxChargeAmount {
			return nil, fmt.Errorf("%w: total_budget exceeds chargeledger max", fabrica.ErrOverflow)
		}
		pl.RootMax = uint64(inv.TotalBudget)
		sl, err := chargeledger.NewScopeLedger(pl.RootScope, pl.RootMax, pl.NetworkID, pl.ResourceID)
		if err != nil {
			return nil, err
		}
		snap := sl.Snapshot()
		pl.ReceiptHead = snap.ReceiptHead
		pl.StateRoot = snap.StateRoot
	}
	return pl, nil
}

func (a *Admitter) loadLedgerLocked() (*persistedLedger, *chargeledger.ScopeLedger, error) {
	info, err := os.Lstat(a.ledgerPath)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxLedgerBytes {
		return nil, nil, fmt.Errorf("%w: invalid ledger file", ErrCorruptLedger)
	}
	f, err := os.Open(a.ledgerPath)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxLedgerBytes+1))
	if err != nil {
		return nil, nil, err
	}
	if len(data) > maxLedgerBytes {
		return nil, nil, fmt.Errorf("%w: ledger exceeds limit", ErrCorruptLedger)
	}
	var pl persistedLedger
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&pl); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, nil, fmt.Errorf("%w: trailing ledger JSON", ErrCorruptLedger)
	}
	if pl.Schema != LedgerSchema || pl.SignerPubHex != a.signerPubHex || pl.RootScope != rootScopeName {
		return nil, nil, fmt.Errorf("%w: ledger header mismatch", ErrCorruptLedger)
	}
	if pl.Bindings == nil {
		pl.Bindings = make(map[string]LeaseBinding)
	}
	if pl.RootMax == 0 {
		if len(pl.Receipts) > 0 {
			return nil, nil, fmt.Errorf("%w: receipts present without root_max", ErrCorruptLedger)
		}
		return &pl, nil, nil
	}
	sl, err := chargeledger.NewScopeLedger(pl.RootScope, pl.RootMax, pl.NetworkID, pl.ResourceID)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}
	for i, orig := range pl.Receipts {
		if err := chargeledger.VerifySignedScopeReceipt(orig, a.signerPub); err != nil {
			return nil, nil, fmt.Errorf("%w: receipt[%d] signature: %v", ErrCorruptLedger, i, err)
		}
		var (
			replayed chargeledger.SignedScopeReceipt
			rErr     error
		)
		r := orig.Receipt
		switch r.Action {
		case chargeledger.ScopeReserve:
			replayed, rErr = sl.Reserve(r.FromScope, r.RefID, r.Amount, a.signer)
		case chargeledger.ScopeCommit:
			replayed, rErr = sl.Commit(r.RefID, r.Consumed, a.signer)
		case chargeledger.ScopeRelease:
			replayed, rErr = sl.Release(r.RefID, a.signer)
		case chargeledger.ScopeTransfer:
			replayed, rErr = sl.Transfer(r.FromScope, r.ToScope, r.Amount, a.signer)
		case chargeledger.ScopeReclaim:
			replayed, rErr = sl.Reclaim(r.FromScope, r.ToScope, r.Amount, a.signer)
		default:
			return nil, nil, fmt.Errorf("%w: receipt[%d] unknown action %q", ErrCorruptLedger, i, r.Action)
		}
		if rErr != nil || replayed.Receipt != orig.Receipt {
			return nil, nil, fmt.Errorf("%w: receipt[%d] replay mismatch", ErrCorruptLedger, i)
		}
	}
	if err := sl.VerifyConservation(); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}
	if err := sl.VerifyReceiptChain(a.signerPub); err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrCorruptLedger, err)
	}
	snap := sl.Snapshot()
	if snap.ReceiptHead != pl.ReceiptHead || snap.StateRoot != pl.StateRoot {
		return nil, nil, fmt.Errorf("%w: receipt head or state root mismatch", ErrCorruptLedger)
	}
	return &pl, sl, nil
}

func (a *Admitter) persistLedgerOrRollbackLocked(pl *persistedLedger, sl *chargeledger.ScopeLedger, backup fabrica.State) error {
	if sl != nil {
		if err := sl.VerifyConservation(); err != nil {
			return errors.Join(err, a.rollbackStoreLocked(backup))
		}
		snap := sl.Snapshot()
		pl.ReceiptHead = snap.ReceiptHead
		pl.StateRoot = snap.StateRoot
		pl.Receipts = sl.Receipts()
	}
	if err := writeJSONAtomic(a.ledgerPath, pl); err != nil {
		return errors.Join(err, a.rollbackStoreLocked(backup))
	}
	return nil
}

func (a *Admitter) rollbackStoreLocked(backup fabrica.State) error {
	return writeJSONAtomic(a.statePath, backup)
}

func settleTerminalLocked(pl *persistedLedger, sl *chargeledger.ScopeLedger, items []fabrica.Reservation, signer ed25519.PrivateKey) ([]chargeledger.SignedScopeReceipt, error) {
	var emitted []chargeledger.SignedScopeReceipt
	for _, r := range items {
		b, ok := pl.Bindings[r.ID]
		if !ok {
			continue
		}
		if !b.matches(r) {
			return nil, ErrBindingMismatch
		}
		b.Status = r.Status
		if sl != nil && b.BudgetRefID != "" && !b.BudgetSettled {
			sr, err := sl.Commit(b.BudgetRefID, uint64(r.FinalCost), signer)
			if err != nil {
				return nil, err
			}
			emitted = append(emitted, sr)
			b.BudgetSettled = true
		}
		pl.Bindings[r.ID] = b
	}
	return emitted, nil
}

func buildTranscript(res fabrica.Reservation, b LeaseBinding, after fabrica.MachineStatus, receipts []chargeledger.SignedScopeReceipt) Transcript {
	t := Transcript{
		Reservation:    res,
		Binding:        b,
		After:          after,
		BudgetReceipts: receipts,
	}
	t.Digest = nex.Hash(struct {
		Domain string     `json:"domain"`
		Body   Transcript `json:"body"`
	}{"nectere/fabrica-transcript/v1", t})
	return t
}

func findMachineStatus(snap fabrica.Snapshot, machineID string) fabrica.MachineStatus {
	for _, ms := range snap.Machines {
		if ms.ID == machineID {
			return capacityStatus(ms)
		}
	}
	return fabrica.MachineStatus{ID: machineID}
}

func collectVisibleDevices(res fabrica.Reservation) []int64 {
	var out []int64
	for _, g := range res.Accelerators {
		out = append(out, g.DeviceIDs...)
	}
	return out
}

func cloneBinding(b LeaseBinding) LeaseBinding {
	b.VisibleDevices = slices.Clone(b.VisibleDevices)
	b.Before = capacityStatus(b.Before)
	b.During = capacityStatus(b.During)
	return b
}

func cloneStrMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (a *Admitter) withLock(fn func() error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ensureRegularOrAbsent(a.lockPath); err != nil {
		return err
	}
	lf, err := os.OpenFile(a.lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lf.Close()
	if err := lockAdmitFile(lf); err != nil {
		return err
	}
	defer func() { _ = unlockAdmitFile(lf) }()
	return fn()
}

func loadOrCreateSigner(path string) (ed25519.PrivateKey, error) {
	if err := ensureRegularOrAbsent(path); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		_, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		if err := writeBytesAtomic(path, priv); err != nil {
			return nil, err
		}
		return priv, nil
	} else if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxKeyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: invalid signer key length %d", ErrCorruptLedger, len(raw))
	}
	return ed25519.PrivateKey(raw), nil
}

func ensureRegularOrAbsent(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %q is not a regular file", ErrCorruptLedger, path)
	}
	return nil
}

func writeJSONAtomic(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return writeBytesAtomic(path, append(data, '\n'))
}

func writeBytesAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := ensureRegularOrAbsent(path); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}
