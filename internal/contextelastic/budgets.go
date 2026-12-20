package contextelastic

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
)

// ErrBudgetExceeded is returned when an allocation, reservation, borrow, or
// spend violates parent/child bounds, hard windows, or headroom reserves.
var ErrBudgetExceeded = errors.New("contextelastic: budget exceeded")

// BudgetLevel identifies a node's tier in the hierarchical budget tree:
// root -> coordinator / worker_pool / verifier_reserve -> member -> task_gen -> phase -> tool_result.
type BudgetLevel string

const (
	BudgetLevelRoot            BudgetLevel = "root"
	BudgetLevelCoordinator     BudgetLevel = "coordinator"
	BudgetLevelWorkerPool      BudgetLevel = "worker_pool"
	BudgetLevelVerifierReserve BudgetLevel = "verifier_reserve"
	BudgetLevelMember          BudgetLevel = "member"
	BudgetLevelTaskGen         BudgetLevel = "task_gen"
	BudgetLevelPhase           BudgetLevel = "phase"
	BudgetLevelToolResult      BudgetLevel = "tool_result"
)

// Valid reports whether l is a recognized BudgetLevel.
func (l BudgetLevel) Valid() bool {
	return l.Rank() >= 0
}

// Rank returns 0..5 for root..tool_result, or -1 if invalid.
func (l BudgetLevel) Rank() int {
	switch l {
	case BudgetLevelRoot:
		return 0
	case BudgetLevelCoordinator, BudgetLevelWorkerPool, BudgetLevelVerifierReserve:
		return 1
	case BudgetLevelMember:
		return 2
	case BudgetLevelTaskGen:
		return 3
	case BudgetLevelPhase:
		return 4
	case BudgetLevelToolResult:
		return 5
	default:
		return -1
	}
}

// BudgetLane isolates verifier budgets from implementation/coordinator budgets.
type BudgetLane string

const (
	BudgetLaneRoot        BudgetLane = "root"
	BudgetLaneCoordinator BudgetLane = "coordinator"
	BudgetLaneWorker      BudgetLane = "worker"
	BudgetLaneVerifier    BudgetLane = "verifier"
)

// BudgetNodeState tracks lifecycle status for a node in BudgetLedger.
type BudgetNodeState string

const (
	BudgetNodeActive    BudgetNodeState = "active"
	BudgetNodeCompleted BudgetNodeState = "completed"
	BudgetNodeCanceled  BudgetNodeState = "canceled"
	BudgetNodeRestarted BudgetNodeState = "restarted"
)

// HeadroomReservation reserves provider completion/thinking headroom,
// mandatory tool schema, L0 pinned context, and recovery allowance before
// admitting optional working-set material.
type HeadroomReservation struct {
	OutputTokens     int64 `json:"output_tokens"`
	ReasoningTokens  int64 `json:"reasoning_tokens"`
	ToolSchemaTokens int64 `json:"tool_schema_tokens"`
	PinnedTokens     int64 `json:"pinned_tokens"`
	RecoveryTokens   int64 `json:"recovery_tokens"`
}

// Validate checks that all reserved headroom components are >= 0 and sum without overflow.
func (h HeadroomReservation) Validate() error {
	fields := map[string]int64{
		"output_tokens":      h.OutputTokens,
		"reasoning_tokens":   h.ReasoningTokens,
		"tool_schema_tokens": h.ToolSchemaTokens,
		"pinned_tokens":      h.PinnedTokens,
		"recovery_tokens":    h.RecoveryTokens,
	}
	for name, val := range fields {
		if val < 0 {
			return fmt.Errorf("%w: headroom.%s must be >= 0", ErrInvalidRecord, name)
		}
	}
	_, err := h.MandatoryTotal()
	return err
}

// PinnedMinimum returns mandatory tool schema plus L0 pinned context tokens.
func (h HeadroomReservation) PinnedMinimum() (int64, error) {
	return budgetAddInt64(h.ToolSchemaTokens, h.PinnedTokens)
}

// ProviderReserve returns provider completion, reasoning, and recovery headroom.
func (h HeadroomReservation) ProviderReserve() (int64, error) {
	sum, err := budgetAddInt64(h.OutputTokens, h.ReasoningTokens)
	if err != nil {
		return 0, err
	}
	return budgetAddInt64(sum, h.RecoveryTokens)
}

// MandatoryTotal returns the total mandatory reserve across all headroom components.
func (h HeadroomReservation) MandatoryTotal() (int64, error) {
	pins, err := h.PinnedMinimum()
	if err != nil {
		return 0, err
	}
	prov, err := h.ProviderReserve()
	if err != nil {
		return 0, err
	}
	return budgetAddInt64(pins, prov)
}

// LocalResourceCaps tracks local CPU, memory, and backing-store limits
// separately from provider token and call budgets.
type LocalResourceCaps struct {
	MaxCPUMillis         int64 `json:"max_cpu_millis"`
	MaxMemoryBytes       int64 `json:"max_memory_bytes"`
	MaxBackingStoreBytes int64 `json:"max_backing_store_bytes"`
}

// Validate checks non-negative local resource caps.
func (c LocalResourceCaps) Validate() error {
	if c.MaxCPUMillis < 0 || c.MaxMemoryBytes < 0 || c.MaxBackingStoreBytes < 0 {
		return fmt.Errorf("%w: local resource caps must be >= 0", ErrInvalidRecord)
	}
	return nil
}

// LocalResourceUsage tracks live local CPU, memory, and backing-store consumption.
type LocalResourceUsage struct {
	CPUMillis         int64 `json:"cpu_millis"`
	MemoryBytes       int64 `json:"memory_bytes"`
	BackingStoreBytes int64 `json:"backing_store_bytes"`
}

// Validate checks non-negative local resource usage deltas.
func (u LocalResourceUsage) Validate() error {
	if u.CPUMillis < 0 || u.MemoryBytes < 0 || u.BackingStoreBytes < 0 {
		return fmt.Errorf("%w: local resource usage must be >= 0", ErrInvalidRecord)
	}
	return nil
}

// BudgetNodeConfig configures a root or child budget node.
type BudgetNodeConfig struct {
	NodeID              string              `json:"node_id"`
	ParentID            string              `json:"parent_id,omitempty"`
	ScopeID             string              `json:"scope_id"`
	Level               BudgetLevel         `json:"level"`
	Metering            MeteringClass       `json:"metering_class"`
	AllocatedUnits      int64               `json:"allocated_units"`
	SoftBorrowLimit     int64               `json:"soft_borrow_limit,omitempty"`
	MinReserveUnits     int64               `json:"min_reserve_units,omitempty"`
	AllowLend           bool                `json:"allow_lend,omitempty"`
	HardWindowTokens    int64               `json:"hard_window_tokens,omitempty"`
	ElasticTargetTokens int64               `json:"elastic_target_tokens,omitempty"`
	Headroom            HeadroomReservation `json:"headroom"`
}

// BudgetNodeSnapshot is an immutable point-in-time view of a budget node.
type BudgetNodeSnapshot struct {
	NodeID              string              `json:"node_id"`
	ParentID            string              `json:"parent_id,omitempty"`
	ScopeID             string              `json:"scope_id"`
	Level               BudgetLevel         `json:"level"`
	Lane                BudgetLane          `json:"lane"`
	State               BudgetNodeState     `json:"state"`
	Metering            MeteringClass       `json:"metering_class"`
	AllocatedUnits      int64               `json:"allocated_units"`
	SoftBorrowLimit     int64               `json:"soft_borrow_limit"`
	MinReserveUnits     int64               `json:"min_reserve_units"`
	AllowLend           bool                `json:"allow_lend"`
	HardWindowTokens    int64               `json:"hard_window_tokens"`
	ElasticTargetTokens int64               `json:"elastic_target_tokens"`
	Headroom            HeadroomReservation `json:"headroom"`
	DirectSpentUnits    int64               `json:"direct_spent_units"`
	SubtreeSpentUnits   int64               `json:"subtree_spent_units"`
	DirectInputTokens   int64               `json:"direct_input_tokens"`
	DirectOutputTokens  int64               `json:"direct_output_tokens"`
	DirectCachedTokens  int64               `json:"direct_cached_tokens"`
	DirectThinkTokens   int64               `json:"direct_thinking_tokens"`
	SubtreeInputTokens  int64               `json:"subtree_input_tokens"`
	SubtreeOutputTokens int64               `json:"subtree_output_tokens"`
	SubtreeCachedTokens int64               `json:"subtree_cached_tokens"`
	SubtreeThinkTokens  int64               `json:"subtree_thinking_tokens"`
	ReservedUnits       int64               `json:"reserved_units"`
	BorrowedUnits       int64               `json:"borrowed_units"`
	LentUnits           int64               `json:"lent_units"`
	ChildAllocatedSum   int64               `json:"child_allocated_sum"`
	RequestCount        int64               `json:"request_count"`
	RestartCount        int                 `json:"restart_count"`
}

// EffectiveAllowance returns AllocatedUnits + BorrowedUnits - LentUnits.
func (s BudgetNodeSnapshot) EffectiveAllowance() int64 {
	return s.AllocatedUnits + s.BorrowedUnits - s.LentUnits
}

// RemainingAvailable returns unspent, unreserved, unallocated capacity at this node.
func (s BudgetNodeSnapshot) RemainingAvailable() int64 {
	return s.EffectiveAllowance() - s.DirectSpentUnits - s.ReservedUnits - s.ChildAllocatedSum
}

// SpareSoftCapacity returns capacity eligible to be soft-lent to same-lane peers.
func (s BudgetNodeSnapshot) SpareSoftCapacity() int64 {
	if !s.AllowLend || s.Lane == BudgetLaneVerifier || s.State != BudgetNodeActive {
		return 0
	}
	avail := s.AllocatedUnits - s.DirectSpentUnits - s.ReservedUnits - s.ChildAllocatedSum - s.LentUnits - s.MinReserveUnits
	if avail < 0 {
		return 0
	}
	return avail
}

// OptionalHardCapacity returns hard window tokens minus mandatory headroom.
func (s BudgetNodeSnapshot) OptionalHardCapacity() int64 {
	if s.HardWindowTokens <= 0 {
		return 0
	}
	mand, err := s.Headroom.MandatoryTotal()
	if err != nil {
		return 0
	}
	return max(0, s.HardWindowTokens-mand)
}

// OptionalElasticCapacity returns elastic target tokens minus mandatory headroom.
func (s BudgetNodeSnapshot) OptionalElasticCapacity() int64 {
	if s.ElasticTargetTokens <= 0 {
		return 0
	}
	mand, err := s.Headroom.MandatoryTotal()
	if err != nil {
		return 0
	}
	return max(0, s.ElasticTargetTokens-mand)
}

// BorrowLease tracks one temporary soft-capacity borrow between nodes.
type BorrowLease struct {
	BorrowID   string `json:"borrow_id"`
	BorrowerID string `json:"borrower_id"`
	DonorID    string `json:"donor_id"`
	Units      int64  `json:"units"`
	Returned   bool   `json:"returned"`
}

// SpendInput records one actual provider request against a node with idempotent
// RequestID deduplication so nested trees never double-debit.
type SpendInput struct {
	RequestID     string        `json:"request_id"`
	NodeID        string        `json:"node_id"`
	ReservationID string        `json:"reservation_id,omitempty"`
	Usage         UsageCounters `json:"usage"`
	Metering      MeteringClass `json:"metering_class,omitempty"`
	ExtraUnits    int64         `json:"extra_units,omitempty"`
	AllowOverrun  bool          `json:"allow_overrun,omitempty"`
}

// SpendReceipt records the reconciled single-count debit for one RequestID.
type SpendReceipt struct {
	RequestID    string `json:"request_id"`
	NodeID       string `json:"node_id"`
	DebitedUnits int64  `json:"debited_units"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	TotalTokens  int64  `json:"total_tokens"`
	Duplicate    bool   `json:"duplicate"`
	OverBudget   bool   `json:"over_budget,omitempty"`
}

// BudgetPreviewRequest describes a read-only admission/phase budget preview,
// including synthetic burst fan-in counts.
type BudgetPreviewRequest struct {
	ActiveOptionalTokens    int64 `json:"active_optional_tokens"`
	ActiveMandatoryTokens   int64 `json:"active_mandatory_tokens"`
	IncomingOptionalTokens  int64 `json:"incoming_optional_tokens"`
	IncomingMandatoryTokens int64 `json:"incoming_mandatory_tokens"`
	FanInCount              int   `json:"fan_in_count"`
}

// BudgetPreview captures non-mutating P1b budget targets and hard-window checks.
type BudgetPreview struct {
	NodeID                       string          `json:"node_id"`
	HardWindowTokens             int64           `json:"hard_window_tokens"`
	ElasticTargetTokens          int64           `json:"elastic_target_tokens"`
	ReservedHeadroomTokens       int64           `json:"reserved_headroom_tokens"`
	PinnedMinimumTokens          int64           `json:"pinned_minimum_tokens"`
	PhaseAvailableOptionalTokens int64           `json:"phase_available_optional_tokens"`
	HardAvailableOptionalTokens  int64           `json:"hard_available_optional_tokens"`
	PerResultTargetTokens        int64           `json:"per_result_target_tokens"`
	PreferShorten                bool            `json:"prefer_shorten"`
	HardLimitExceeded            bool            `json:"hard_limit_exceeded"`
	ShouldBlock                  bool            `json:"should_block"`
	BlockHardLimit               *BlockHardLimit `json:"block_hard_limit,omitempty"`
	CursorAdvanceAllowed         bool            `json:"cursor_advance_allowed"`
}

type budgetNode struct {
	cfg                 BudgetNodeConfig
	lane                BudgetLane
	state               BudgetNodeState
	directSpentUnits    int64
	subtreeSpentUnits   int64
	directInputTokens   int64
	directOutputTokens  int64
	directCachedTokens  int64
	directThinkTokens   int64
	subtreeInputTokens  int64
	subtreeOutputTokens int64
	subtreeCachedTokens int64
	subtreeThinkTokens  int64
	reservedUnits       int64
	borrowedUnits       int64
	lentUnits           int64
	childAllocatedSum   int64
	requestCount        int64
	restartCount        int
	children            []string
	reservations        map[string]int64
}

func (n *budgetNode) snapshot() BudgetNodeSnapshot {
	return BudgetNodeSnapshot{
		NodeID:              n.cfg.NodeID,
		ParentID:            n.cfg.ParentID,
		ScopeID:             n.cfg.ScopeID,
		Level:               n.cfg.Level,
		Lane:                n.lane,
		State:               n.state,
		Metering:            n.cfg.Metering,
		AllocatedUnits:      n.cfg.AllocatedUnits,
		SoftBorrowLimit:     n.cfg.SoftBorrowLimit,
		MinReserveUnits:     n.cfg.MinReserveUnits,
		AllowLend:           n.cfg.AllowLend,
		HardWindowTokens:    n.cfg.HardWindowTokens,
		ElasticTargetTokens: n.cfg.ElasticTargetTokens,
		Headroom:            n.cfg.Headroom,
		DirectSpentUnits:    n.directSpentUnits,
		SubtreeSpentUnits:   n.subtreeSpentUnits,
		DirectInputTokens:   n.directInputTokens,
		DirectOutputTokens:  n.directOutputTokens,
		DirectCachedTokens:  n.directCachedTokens,
		DirectThinkTokens:   n.directThinkTokens,
		SubtreeInputTokens:  n.subtreeInputTokens,
		SubtreeOutputTokens: n.subtreeOutputTokens,
		SubtreeCachedTokens: n.subtreeCachedTokens,
		SubtreeThinkTokens:  n.subtreeThinkTokens,
		ReservedUnits:       n.reservedUnits,
		BorrowedUnits:       n.borrowedUnits,
		LentUnits:           n.lentUnits,
		ChildAllocatedSum:   n.childAllocatedSum,
		RequestCount:        n.requestCount,
		RestartCount:        n.restartCount,
	}
}

func (n *budgetNode) effectiveAllowance() int64 {
	return n.cfg.AllocatedUnits + n.borrowedUnits - n.lentUnits
}

func (n *budgetNode) remainingAvailable() int64 {
	return n.effectiveAllowance() - n.directSpentUnits - n.reservedUnits - n.childAllocatedSum
}

func (n *budgetNode) spareSoftCapacity() int64 {
	if !n.cfg.AllowLend || n.lane == BudgetLaneVerifier || n.state != BudgetNodeActive {
		return 0
	}
	avail := n.cfg.AllocatedUnits - n.directSpentUnits - n.reservedUnits - n.childAllocatedSum - n.lentUnits - n.cfg.MinReserveUnits
	if avail < 0 {
		return 0
	}
	return avail
}

// BudgetLedger enforces hierarchical elastic budgets with strict child<=parent
// caps, verifier-reserve isolation, headroom reservations, single-count
// request aggregation, soft borrow/return on completion/cancel/restart, and
// separate local CPU/memory/backing-store caps.
type BudgetLedger struct {
	mu           sync.RWMutex
	revision     uint64
	rootID       string
	nodes        map[string]*budgetNode
	borrows      map[string]*BorrowLease
	seenRequests map[string]SpendReceipt
	localCaps    LocalResourceCaps
	localUsage   LocalResourceUsage
	hasOverrun   bool
}

// NewBudgetLedger creates a new hierarchical BudgetLedger rooted at rootCfg.
func NewBudgetLedger(rootCfg BudgetNodeConfig) (*BudgetLedger, error) {
	if rootCfg.Level != BudgetLevelRoot {
		return nil, fmt.Errorf("%w: root node must have level %q", ErrInvalidRecord, BudgetLevelRoot)
	}
	if rootCfg.ParentID != "" {
		return nil, fmt.Errorf("%w: root node cannot specify parent_id", ErrInvalidRecord)
	}
	if err := validateNodeConfigCore(rootCfg); err != nil {
		return nil, err
	}
	root := &budgetNode{
		cfg:          rootCfg,
		lane:         BudgetLaneRoot,
		state:        BudgetNodeActive,
		reservations: make(map[string]int64),
	}
	return &BudgetLedger{
		revision:     1,
		rootID:       rootCfg.NodeID,
		nodes:        map[string]*budgetNode{rootCfg.NodeID: root},
		borrows:      make(map[string]*BorrowLease),
		seenRequests: make(map[string]SpendReceipt),
	}, nil
}

// Revision returns the monotonic budget revision counter.
func (l *BudgetLedger) Revision() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.revision
}

// Root returns an immutable snapshot of the root budget node.
func (l *BudgetLedger) Root() BudgetNodeSnapshot {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.nodes[l.rootID].snapshot()
}

// Node returns an immutable snapshot of nodeID if present.
func (l *BudgetLedger) Node(nodeID string) (BudgetNodeSnapshot, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	n, ok := l.nodes[nodeID]
	if !ok {
		return BudgetNodeSnapshot{}, false
	}
	return n.snapshot(), true
}

// AllocateChild allocates a child budget node under cfg.ParentID, strictly
// enforcing parent-child rank, child<=parent allowance and window limits,
// headroom feasibility, and verifier lane inheritance.
func (l *BudgetLedger) AllocateChild(cfg BudgetNodeConfig) (BudgetNodeSnapshot, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if cfg.Level == BudgetLevelRoot || cfg.ParentID == "" {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: child node requires non-root level and parent_id", ErrInvalidRecord)
	}
	if err := validateNodeConfigCore(cfg); err != nil {
		return BudgetNodeSnapshot{}, err
	}
	if _, exists := l.nodes[cfg.NodeID]; exists {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: duplicate node_id %q", ErrInvalidRecord, cfg.NodeID)
	}
	parent, ok := l.nodes[cfg.ParentID]
	if !ok {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: parent node %q not found", ErrInvalidRecord, cfg.ParentID)
	}
	if parent.state != BudgetNodeActive {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: parent node %q is %s", ErrInvalidTransition, parent.cfg.NodeID, parent.state)
	}
	if !validParentChildLevels(parent.cfg.Level, cfg.Level) {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: invalid hierarchy %s -> %s", ErrInvalidRecord, parent.cfg.Level, cfg.Level)
	}

	// Enforce child <= parent allocation, permanent base backing (never sub-allocate
	// temporary soft borrows into persistent child allocations), and remaining allowance.
	if cfg.AllocatedUnits > parent.cfg.AllocatedUnits {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: child allocation %d exceeds parent allocation %d", ErrBudgetExceeded, cfg.AllocatedUnits, parent.cfg.AllocatedUnits)
	}
	unallocatedBase := parent.cfg.AllocatedUnits - parent.childAllocatedSum
	if cfg.AllocatedUnits > unallocatedBase {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: child allocation %d exceeds parent unallocated base %d", ErrBudgetExceeded, cfg.AllocatedUnits, unallocatedBase)
	}
	if cfg.AllocatedUnits > parent.remainingAvailable() {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: child allocation %d exceeds parent remaining %d", ErrBudgetExceeded, cfg.AllocatedUnits, parent.remainingAvailable())
	}

	// Inherit or clamp window/elastic bounds so child never exceeds parent.
	if parent.cfg.HardWindowTokens > 0 {
		if cfg.HardWindowTokens == 0 {
			cfg.HardWindowTokens = parent.cfg.HardWindowTokens
		} else if cfg.HardWindowTokens > parent.cfg.HardWindowTokens {
			return BudgetNodeSnapshot{}, fmt.Errorf("%w: child hard_window_tokens %d exceeds parent %d", ErrBudgetExceeded, cfg.HardWindowTokens, parent.cfg.HardWindowTokens)
		}
	}
	if parent.cfg.ElasticTargetTokens > 0 {
		if cfg.ElasticTargetTokens == 0 {
			cfg.ElasticTargetTokens = min(parent.cfg.ElasticTargetTokens, cfg.HardWindowTokens)
			if cfg.HardWindowTokens == 0 {
				cfg.ElasticTargetTokens = parent.cfg.ElasticTargetTokens
			}
		} else if cfg.ElasticTargetTokens > parent.cfg.ElasticTargetTokens {
			return BudgetNodeSnapshot{}, fmt.Errorf("%w: child elastic_target_tokens %d exceeds parent %d", ErrBudgetExceeded, cfg.ElasticTargetTokens, parent.cfg.ElasticTargetTokens)
		}
	}
	if cfg.HardWindowTokens > 0 && cfg.ElasticTargetTokens > cfg.HardWindowTokens {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: elastic_target_tokens %d exceeds hard_window_tokens %d", ErrBudgetExceeded, cfg.ElasticTargetTokens, cfg.HardWindowTokens)
	}
	if mand, err := cfg.Headroom.MandatoryTotal(); err != nil {
		return BudgetNodeSnapshot{}, err
	} else if cfg.HardWindowTokens > 0 && mand > cfg.HardWindowTokens {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: mandatory headroom %d exceeds hard_window_tokens %d", ErrBudgetExceeded, mand, cfg.HardWindowTokens)
	}

	lane := deriveChildLane(parent.lane, cfg.Level)
	if lane == BudgetLaneVerifier {
		cfg.AllowLend = false
	}

	node := &budgetNode{
		cfg:          cfg,
		lane:         lane,
		state:        BudgetNodeActive,
		reservations: make(map[string]int64),
	}
	l.nodes[cfg.NodeID] = node
	parent.children = append(parent.children, cfg.NodeID)
	parent.childAllocatedSum += cfg.AllocatedUnits
	l.revision++
	return node.snapshot(), nil
}

// Reserve places an active unit reservation on nodeID if remaining allowance permits.
func (l *BudgetLedger) Reserve(nodeID, reservationID string, units int64) error {
	if err := ValidateOpaqueToken("budget.reservation_id", reservationID, true); err != nil {
		return err
	}
	if units <= 0 {
		return fmt.Errorf("%w: reservation units must be > 0", ErrInvalidRecord)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	n, ok := l.nodes[nodeID]
	if !ok {
		return fmt.Errorf("%w: node %q not found", ErrInvalidRecord, nodeID)
	}
	if n.state != BudgetNodeActive {
		return fmt.Errorf("%w: node %q is %s", ErrInvalidTransition, nodeID, n.state)
	}
	if _, dup := n.reservations[reservationID]; dup {
		return fmt.Errorf("%w: duplicate reservation_id %q", ErrInvalidRecord, reservationID)
	}
	if units > n.remainingAvailable() {
		return fmt.Errorf("%w: reservation %d exceeds node %s remaining %d", ErrBudgetExceeded, units, nodeID, n.remainingAvailable())
	}
	n.reservations[reservationID] = units
	n.reservedUnits += units
	l.revision++
	return nil
}

// ReleaseReservation releases an unspent reservation on nodeID.
func (l *BudgetLedger) ReleaseReservation(nodeID, reservationID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, ok := l.nodes[nodeID]
	if !ok {
		return fmt.Errorf("%w: node %q not found", ErrInvalidRecord, nodeID)
	}
	amt, ok := n.reservations[reservationID]
	if !ok {
		return fmt.Errorf("%w: reservation %q not found on %q", ErrInvalidRecord, reservationID, nodeID)
	}
	delete(n.reservations, reservationID)
	n.reservedUnits -= amt
	l.revision++
	return nil
}

// BorrowSoft temporarily lends spare soft capacity from donorID to borrowerID.
// Independent verifier reserves can never be borrowed for implementation or
// coordination.
func (l *BudgetLedger) BorrowSoft(borrowerID, donorID, borrowID string, units int64) (BorrowLease, error) {
	if err := ValidateOpaqueToken("budget.borrow_id", borrowID, true); err != nil {
		return BorrowLease{}, err
	}
	if units <= 0 {
		return BorrowLease{}, fmt.Errorf("%w: borrow units must be > 0", ErrInvalidRecord)
	}
	if borrowerID == donorID {
		return BorrowLease{}, fmt.Errorf("%w: node cannot borrow from itself", ErrInvalidRecord)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if _, exists := l.borrows[borrowID]; exists {
		return BorrowLease{}, fmt.Errorf("%w: duplicate borrow_id %q", ErrInvalidRecord, borrowID)
	}
	borrower, ok := l.nodes[borrowerID]
	if !ok {
		return BorrowLease{}, fmt.Errorf("%w: borrower %q not found", ErrInvalidRecord, borrowerID)
	}
	donor, ok := l.nodes[donorID]
	if !ok {
		return BorrowLease{}, fmt.Errorf("%w: donor %q not found", ErrInvalidRecord, donorID)
	}
	if borrower.state != BudgetNodeActive || donor.state != BudgetNodeActive {
		return BorrowLease{}, fmt.Errorf("%w: borrower and donor must be active", ErrInvalidTransition)
	}
	// Hard invariant: never borrow independent verifier reserve for implementation/coordination.
	if donor.lane == BudgetLaneVerifier || donor.cfg.Level == BudgetLevelVerifierReserve {
		return BorrowLease{}, fmt.Errorf("%w: cannot borrow independent verifier reserve %q", ErrAuthorityDenied, donorID)
	}
	if borrower.lane == BudgetLaneVerifier && donor.lane != BudgetLaneVerifier {
		return BorrowLease{}, fmt.Errorf("%w: verifier node %q cannot borrow from non-verifier %q", ErrAuthorityDenied, borrowerID, donorID)
	}
	if !donor.cfg.AllowLend {
		return BorrowLease{}, fmt.Errorf("%w: donor %q does not permit soft lending", ErrPolicyDenied, donorID)
	}
	if slices.Contains(l.ancestorChain(donor), borrowerID) {
		return BorrowLease{}, fmt.Errorf("%w: node %q cannot borrow from its descendant %q", ErrPolicyDenied, borrowerID, donorID)
	}
	if l.hasActiveBorrowPathLocked(borrowerID, donorID) {
		return BorrowLease{}, fmt.Errorf("%w: circular soft borrow %s -> %s disallowed", ErrPolicyDenied, donorID, borrowerID)
	}
	if borrower.cfg.SoftBorrowLimit <= 0 || borrower.borrowedUnits+units > borrower.cfg.SoftBorrowLimit {
		return BorrowLease{}, fmt.Errorf("%w: borrow %d exceeds soft_borrow_limit %d", ErrBudgetExceeded, borrower.borrowedUnits+units, borrower.cfg.SoftBorrowLimit)
	}
	if units > donor.spareSoftCapacity() {
		return BorrowLease{}, fmt.Errorf("%w: borrow %d exceeds donor %q spare soft capacity %d", ErrBudgetExceeded, units, donorID, donor.spareSoftCapacity())
	}

	lease := &BorrowLease{
		BorrowID:   borrowID,
		BorrowerID: borrowerID,
		DonorID:    donorID,
		Units:      units,
		Returned:   false,
	}
	l.borrows[borrowID] = lease
	donor.lentUnits += units
	borrower.borrowedUnits += units
	l.revision++
	return *lease, nil
}

// ReturnBorrow returns an active soft-borrow lease to its donor. If the
// borrower already spent or lent part of the borrowed capacity, only the
// unspent amount returns while consumed units are cleanly settled atomically.
func (l *BudgetLedger) ReturnBorrow(borrowID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	lease, ok := l.borrows[borrowID]
	if !ok {
		return fmt.Errorf("%w: borrow_id %q not found", ErrInvalidRecord, borrowID)
	}
	if lease.Returned {
		return nil
	}

	snap := l.saveSnapshotLocked()
	borrower := l.nodes[lease.BorrowerID]
	donor := l.nodes[lease.DonorID]

	committedNoReserve := borrower.directSpentUnits + borrower.childAllocatedSum + borrower.lentUnits
	withoutLease := borrower.cfg.AllocatedUnits + (borrower.borrowedUnits - lease.Units)
	if borrower.reservedUnits > 0 && committedNoReserve+borrower.reservedUnits > withoutLease {
		return fmt.Errorf("%w: release active reservations on %q before returning borrow %q", ErrBudgetExceeded, borrower.cfg.NodeID, borrowID)
	}
	if excessOverBase := committedNoReserve - withoutLease; excessOverBase > 0 {
		used := min(lease.Units, excessOverBase)
		if err := l.settleConsumedBorrowLocked(borrower, donor, used, make(map[string]bool)); err != nil {
			l.restoreSnapshotLocked(snap)
			return err
		}
	}
	donor.lentUnits -= lease.Units
	borrower.borrowedUnits -= lease.Units
	lease.Returned = true
	l.revision++
	return nil
}

// RecordSpend debits one provider request ONCE at the owning node and
// aggregates the spend up the ancestor chain without double-debiting.
// Replaying the same RequestID is idempotent and never debits twice.
func (l *BudgetLedger) RecordSpend(in SpendInput) (SpendReceipt, error) {
	if err := ValidateOpaqueToken("spend.request_id", in.RequestID, true); err != nil {
		return SpendReceipt{}, err
	}
	if err := in.Usage.Validate(); err != nil {
		return SpendReceipt{}, err
	}
	if in.ExtraUnits < 0 {
		return SpendReceipt{}, fmt.Errorf("%w: extra_units must be >= 0", ErrInvalidRecord)
	}

	inTok, outTok, totalTok, err := NormalizeBudgetTokens(in.Usage)
	if err != nil {
		return SpendReceipt{}, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	n, ok := l.nodes[in.NodeID]
	if !ok {
		return SpendReceipt{}, fmt.Errorf("%w: node %q not found", ErrInvalidRecord, in.NodeID)
	}

	metering := in.Metering
	if metering == "" {
		metering = n.cfg.Metering
	}
	if metering != "" && !metering.Valid() {
		return SpendReceipt{}, fmt.Errorf("%w: invalid metering_class %q", ErrInvalidRecord, metering)
	}

	units := totalTok
	if metering == MeteringCall {
		if in.ExtraUnits > 0 {
			units = in.ExtraUnits
		} else {
			units = 1
		}
	} else if in.ExtraUnits > 0 {
		units = in.ExtraUnits
	}

	if prev, seen := l.seenRequests[in.RequestID]; seen {
		if prev.NodeID != in.NodeID || prev.DebitedUnits != units || prev.TotalTokens != totalTok {
			return SpendReceipt{}, fmt.Errorf("%w: conflicting replay for request_id %q", ErrInvalidRecord, in.RequestID)
		}
		prev.Duplicate = true
		return prev, nil
	}

	if n.state != BudgetNodeActive {
		return SpendReceipt{}, fmt.Errorf("%w: node %q is %s", ErrInvalidTransition, in.NodeID, n.state)
	}

	var releasedReserve int64
	if in.ReservationID != "" {
		amt, resOK := n.reservations[in.ReservationID]
		if !resOK {
			return SpendReceipt{}, fmt.Errorf("%w: reservation %q not found on %q", ErrInvalidRecord, in.ReservationID, in.NodeID)
		}
		releasedReserve = amt
	}

	availWithRelease := n.remainingAvailable() + releasedReserve
	overBudget := units > availWithRelease
	if overBudget && !in.AllowOverrun {
		return SpendReceipt{}, fmt.Errorf("%w: spend %d exceeds node %q available %d", ErrBudgetExceeded, units, in.NodeID, availWithRelease)
	}

	if in.ReservationID != "" {
		delete(n.reservations, in.ReservationID)
		n.reservedUnits -= releasedReserve
	}
	if overBudget {
		l.hasOverrun = true
	}

	n.directSpentUnits += units
	n.directInputTokens += inTok
	n.directOutputTokens += outTok
	n.directCachedTokens += in.Usage.CacheReadTokens
	n.directThinkTokens += in.Usage.ThinkingTokens
	n.requestCount++

	// Aggregate up the tree once (never adding to ancestors' directSpentUnits).
	for curr := n; curr != nil; {
		curr.subtreeSpentUnits += units
		curr.subtreeInputTokens += inTok
		curr.subtreeOutputTokens += outTok
		curr.subtreeCachedTokens += in.Usage.CacheReadTokens
		curr.subtreeThinkTokens += in.Usage.ThinkingTokens
		if curr.cfg.ParentID == "" {
			break
		}
		curr = l.nodes[curr.cfg.ParentID]
	}

	receipt := SpendReceipt{
		RequestID:    in.RequestID,
		NodeID:       in.NodeID,
		DebitedUnits: units,
		InputTokens:  inTok,
		OutputTokens: outTok,
		TotalTokens:  totalTok,
		Duplicate:    false,
		OverBudget:   overBudget,
	}
	l.seenRequests[in.RequestID] = receipt
	l.revision++
	return receipt, nil
}

// CompleteNode finishes an active node that has no remaining active children or
// outstanding lent leases, returning unspent reservations, soft borrows, and
// unused allocation to its parent and donors atomically.
func (l *BudgetLedger) CompleteNode(nodeID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	n, ok := l.nodes[nodeID]
	if !ok {
		return fmt.Errorf("%w: node %q not found", ErrInvalidRecord, nodeID)
	}
	if n.state != BudgetNodeActive {
		return fmt.Errorf("%w: node %q is already %s", ErrInvalidTransition, nodeID, n.state)
	}
	for _, cid := range n.children {
		if l.nodes[cid].state == BudgetNodeActive {
			return fmt.Errorf("%w: cannot complete %q while child %q is active", ErrInvalidTransition, nodeID, cid)
		}
	}
	if n.lentUnits > 0 {
		return fmt.Errorf("%w: cannot complete %q while %d lent units remain active", ErrInvalidTransition, nodeID, n.lentUnits)
	}
	snap := l.saveSnapshotLocked()
	if err := l.closeNodeLocked(l.nodes[nodeID], BudgetNodeCompleted, false); err != nil {
		l.restoreSnapshotLocked(snap)
		return err
	}
	return nil
}

// CancelNode cancels nodeID and recursively closes active descendants atomically,
// returning all active reservations, soft borrows, and unused allocations.
func (l *BudgetLedger) CancelNode(nodeID string) error {
	return l.closeSubtreeAtomically(nodeID, BudgetNodeCanceled, false)
}

// RestartNode atomically returns all active reservations and soft borrows across
// nodeID and its active descendants, preserves historical cumulative spend, and
// marks the restarted generation cleanly closed so replacement generations may start.
func (l *BudgetLedger) RestartNode(nodeID string) error {
	return l.closeSubtreeAtomically(nodeID, BudgetNodeRestarted, true)
}

func (l *BudgetLedger) closeSubtreeAtomically(nodeID string, targetState BudgetNodeState, countRestart bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if _, ok := l.nodes[nodeID]; !ok {
		return fmt.Errorf("%w: node %q not found", ErrInvalidRecord, nodeID)
	}
	snap := l.saveSnapshotLocked()
	if err := l.cascadeCloseLocked(l.nodes[nodeID], targetState, countRestart); err != nil {
		l.restoreSnapshotLocked(snap)
		return err
	}
	return nil
}

func (l *BudgetLedger) cascadeCloseLocked(n *budgetNode, targetState BudgetNodeState, countRestart bool) error {
	if n.cfg.Level == BudgetLevelRoot {
		return fmt.Errorf("%w: cannot cancel or restart root node directly", ErrInvalidTransition)
	}
	for _, cid := range n.children {
		child := l.nodes[cid]
		if child.state == BudgetNodeActive {
			if err := l.cascadeCloseLocked(child, targetState, false); err != nil {
				return err
			}
		}
	}
	if countRestart {
		n.restartCount++
	}
	if n.state != BudgetNodeActive {
		l.revision++
		return nil
	}
	return l.closeNodeLocked(n, targetState, true)
}

func (l *BudgetLedger) closeNodeLocked(n *budgetNode, targetState BudgetNodeState, settleOutgoing bool) error {
	// 1. Release all outstanding unspent reservations.
	clear(n.reservations)
	n.reservedUnits = 0

	// 2. Settle incoming borrows first (including lentUnits in committed) so any
	// multi-hop donor+borrower node consolidates its incoming capacity before settling outgoing lends.
	if err := l.settleIncomingBorrowsLocked(n); err != nil {
		return err
	}

	// 3. Settle outgoing borrows where n is donor before reclaiming n's unused allocation.
	if settleOutgoing && n.lentUnits > 0 {
		if err := l.settleOutgoingBorrowsLocked(n); err != nil {
			return err
		}
	}

	// 4. Reclaim unused base allocation back to parent while retaining spent history.
	if n.cfg.ParentID != "" {
		parent := l.nodes[n.cfg.ParentID]
		committed := n.directSpentUnits + n.childAllocatedSum + n.lentUnits
		if n.cfg.AllocatedUnits > committed {
			unused := n.cfg.AllocatedUnits - committed
			n.cfg.AllocatedUnits = committed
			parent.childAllocatedSum -= unused
		}
	}
	n.state = targetState
	l.revision++
	return nil
}

func (l *BudgetLedger) settleIncomingBorrowsLocked(n *budgetNode) error {
	var borrowIDs []string
	for id, lease := range l.borrows {
		if !lease.Returned && lease.BorrowerID == n.cfg.NodeID {
			borrowIDs = append(borrowIDs, id)
		}
	}
	sort.Strings(borrowIDs)

	committed := n.directSpentUnits + n.childAllocatedSum + n.lentUnits
	deficit := committed - n.cfg.AllocatedUnits
	if deficit < 0 {
		deficit = 0
	}
	for _, id := range borrowIDs {
		lease := l.borrows[id]
		donor := l.nodes[lease.DonorID]
		used := min(deficit, lease.Units)
		if used > 0 {
			if err := l.settleConsumedBorrowLocked(n, donor, used, make(map[string]bool)); err != nil {
				return err
			}
			deficit -= used
		}
		donor.lentUnits -= lease.Units
		n.borrowedUnits -= lease.Units
		lease.Returned = true
	}
	return nil
}

func (l *BudgetLedger) settleOutgoingBorrowsLocked(n *budgetNode) error {
	var keys []string
	for id, lease := range l.borrows {
		if !lease.Returned && lease.DonorID == n.cfg.NodeID {
			keys = append(keys, id)
		}
	}
	sort.Strings(keys)
	for _, id := range keys {
		lease := l.borrows[id]
		b := l.nodes[lease.BorrowerID]
		committed := b.directSpentUnits + b.reservedUnits + b.childAllocatedSum + b.lentUnits
		withoutLease := b.cfg.AllocatedUnits + (b.borrowedUnits - lease.Units)
		if committed > withoutLease {
			needed := min(lease.Units, committed-withoutLease)
			if err := l.settleConsumedBorrowLocked(b, n, needed, make(map[string]bool)); err != nil {
				return err
			}
		}
		b.borrowedUnits -= lease.Units
		n.lentUnits -= lease.Units
		lease.Returned = true
	}
	return nil
}

func (l *BudgetLedger) settleConsumedBorrowLocked(borrower, donor *budgetNode, used int64, visited map[string]bool) error {
	if used <= 0 {
		return nil
	}
	if visited == nil {
		visited = make(map[string]bool)
	}
	if visited[borrower.cfg.NodeID] {
		return fmt.Errorf("%w: circular borrow settlement involving %q", ErrPolicyDenied, borrower.cfg.NodeID)
	}
	visited[borrower.cfg.NodeID] = true
	defer delete(visited, borrower.cfg.NodeID)

	donorBaseFree := donor.cfg.AllocatedUnits - donor.directSpentUnits - donor.reservedUnits - donor.childAllocatedSum
	if donorBaseFree < used {
		shortfall := used - donorBaseFree
		if err := l.pullIncomingBorrowsLocked(donor, shortfall, visited); err != nil {
			return err
		}
		donorBaseFree = donor.cfg.AllocatedUnits - donor.directSpentUnits - donor.reservedUnits - donor.childAllocatedSum
		if donorBaseFree < used {
			return fmt.Errorf("%w: donor %s lacks capacity to settle %d consumed units", ErrBudgetExceeded, donor.cfg.NodeID, used)
		}
	}

	// Check whether donor is an ancestor of borrower.
	ancestors := l.ancestorChain(borrower)
	if slices.Contains(ancestors, donor.cfg.NodeID) {
		l.adjustAncestorChainLocked(borrower, donor.cfg.NodeID, used)
		return nil
	}

	// Otherwise donor is a sibling/peer: move committed capacity up to LCA.
	lcaID := l.lowestCommonAncestor(borrower.cfg.NodeID, donor.cfg.NodeID)
	if lcaID == "" {
		return fmt.Errorf("%w: no common ancestor between %s and %s", ErrInvalidRecord, borrower.cfg.NodeID, donor.cfg.NodeID)
	}
	l.adjustAncestorChainLocked(donor, lcaID, -used)
	l.adjustAncestorChainLocked(borrower, lcaID, used)
	return nil
}

func (l *BudgetLedger) adjustAncestorChainLocked(start *budgetNode, stopExclusive string, delta int64) {
	for curr := start; curr != nil && curr.cfg.NodeID != stopExclusive; {
		curr.cfg.AllocatedUnits += delta
		if curr.cfg.ParentID == "" {
			break
		}
		p := l.nodes[curr.cfg.ParentID]
		p.childAllocatedSum += delta
		curr = p
	}
}

func (l *BudgetLedger) pullIncomingBorrowsLocked(node *budgetNode, shortfall int64, visited map[string]bool) error {
	if shortfall <= 0 {
		return nil
	}
	var inIDs []string
	for id, lease := range l.borrows {
		if !lease.Returned && lease.BorrowerID == node.cfg.NodeID {
			inIDs = append(inIDs, id)
		}
	}
	sort.Strings(inIDs)
	for _, id := range inIDs {
		if shortfall <= 0 {
			break
		}
		lease := l.borrows[id]
		upstreamDonor := l.nodes[lease.DonorID]
		take := min(shortfall, lease.Units)
		if take <= 0 {
			continue
		}
		if err := l.settleConsumedBorrowLocked(node, upstreamDonor, take, visited); err != nil {
			return err
		}
		lease.Units -= take
		upstreamDonor.lentUnits -= take
		node.borrowedUnits -= take
		if lease.Units == 0 {
			lease.Returned = true
		}
		shortfall -= take
	}
	if shortfall > 0 {
		return fmt.Errorf("%w: node %s lacks incoming borrow capacity for %d units", ErrBudgetExceeded, node.cfg.NodeID, shortfall)
	}
	return nil
}

func (l *BudgetLedger) hasActiveBorrowPathLocked(startID, targetID string) bool {
	seen := map[string]bool{startID: true}
	queue := []string{startID}
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		for _, lease := range l.borrows {
			if lease.Returned || lease.DonorID != curr {
				continue
			}
			if lease.BorrowerID == targetID {
				return true
			}
			if !seen[lease.BorrowerID] {
				seen[lease.BorrowerID] = true
				queue = append(queue, lease.BorrowerID)
			}
		}
	}
	return false
}

type ledgerSnapshot struct {
	revision uint64
	nodes    map[string]*budgetNode
	borrows  map[string]*BorrowLease
}

func (l *BudgetLedger) saveSnapshotLocked() ledgerSnapshot {
	nodes := make(map[string]*budgetNode, len(l.nodes))
	for k, n := range l.nodes {
		cp := *n
		cp.children = slices.Clone(n.children)
		cp.reservations = make(map[string]int64, len(n.reservations))
		for rk, rv := range n.reservations {
			cp.reservations[rk] = rv
		}
		nodes[k] = &cp
	}
	borrows := make(map[string]*BorrowLease, len(l.borrows))
	for k, b := range l.borrows {
		cp := *b
		borrows[k] = &cp
	}
	return ledgerSnapshot{
		revision: l.revision,
		nodes:    nodes,
		borrows:  borrows,
	}
}

func (l *BudgetLedger) restoreSnapshotLocked(snap ledgerSnapshot) {
	l.revision = snap.revision
	l.nodes = snap.nodes
	l.borrows = snap.borrows
}

func (l *BudgetLedger) ancestorChain(n *budgetNode) []string {
	var out []string
	for curr := n; curr != nil && curr.cfg.ParentID != ""; {
		out = append(out, curr.cfg.ParentID)
		curr = l.nodes[curr.cfg.ParentID]
	}
	return out
}

func (l *BudgetLedger) lowestCommonAncestor(a, b string) string {
	setA := map[string]bool{a: true}
	for _, id := range l.ancestorChain(l.nodes[a]) {
		setA[id] = true
	}
	if setA[b] {
		return b
	}
	for _, id := range l.ancestorChain(l.nodes[b]) {
		if setA[id] {
			return id
		}
	}
	return ""
}

// SetLocalCaps configures local CPU, memory, and backing-store limits separately
// from token and call budgets.
func (l *BudgetLedger) SetLocalCaps(caps LocalResourceCaps) error {
	if err := caps.Validate(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.localCaps = caps
	l.revision++
	return nil
}

// ReserveLocalResources checks and reserves local CPU, memory, or backing-store bytes.
func (l *BudgetLedger) ReserveLocalResources(delta LocalResourceUsage) error {
	if err := delta.Validate(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if err := checkLocalWithinCaps(l.localCaps, l.localUsage, delta); err != nil {
		return err
	}
	l.localUsage.CPUMillis += delta.CPUMillis
	l.localUsage.MemoryBytes += delta.MemoryBytes
	l.localUsage.BackingStoreBytes += delta.BackingStoreBytes
	l.revision++
	return nil
}

// ReleaseLocalResources releases local CPU, memory, or backing-store usage.
func (l *BudgetLedger) ReleaseLocalResources(delta LocalResourceUsage) error {
	if err := delta.Validate(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.localUsage.CPUMillis = max(0, l.localUsage.CPUMillis-delta.CPUMillis)
	l.localUsage.MemoryBytes = max(0, l.localUsage.MemoryBytes-delta.MemoryBytes)
	l.localUsage.BackingStoreBytes = max(0, l.localUsage.BackingStoreBytes-delta.BackingStoreBytes)
	l.revision++
	return nil
}

// LocalResourceStatus returns current local resource caps and usage.
func (l *BudgetLedger) LocalResourceStatus() (LocalResourceCaps, LocalResourceUsage) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.localCaps, l.localUsage
}

func checkLocalWithinCaps(caps LocalResourceCaps, used, delta LocalResourceUsage) error {
	if caps.MaxCPUMillis > 0 && used.CPUMillis+delta.CPUMillis > caps.MaxCPUMillis {
		return fmt.Errorf("%w: local cpu_millis %d > cap %d", ErrBudgetExceeded, used.CPUMillis+delta.CPUMillis, caps.MaxCPUMillis)
	}
	if caps.MaxMemoryBytes > 0 && used.MemoryBytes+delta.MemoryBytes > caps.MaxMemoryBytes {
		return fmt.Errorf("%w: local memory_bytes %d > cap %d", ErrBudgetExceeded, used.MemoryBytes+delta.MemoryBytes, caps.MaxMemoryBytes)
	}
	if caps.MaxBackingStoreBytes > 0 && used.BackingStoreBytes+delta.BackingStoreBytes > caps.MaxBackingStoreBytes {
		return fmt.Errorf("%w: local backing_store_bytes %d > cap %d", ErrBudgetExceeded, used.BackingStoreBytes+delta.BackingStoreBytes, caps.MaxBackingStoreBytes)
	}
	return nil
}

// PreviewBudget computes a non-mutating P1b per-phase / per-result budget preview
// for nodeID without advancing delivery state or altering reservations.
func (l *BudgetLedger) PreviewBudget(nodeID string, req BudgetPreviewRequest) (BudgetPreview, error) {
	l.mu.RLock()
	n, ok := l.nodes[nodeID]
	if !ok {
		l.mu.RUnlock()
		return BudgetPreview{}, fmt.Errorf("%w: node %q not found", ErrInvalidRecord, nodeID)
	}
	snap := n.snapshot()
	l.mu.RUnlock()
	return ComputeAdmissionBudgetPreview(snap, req)
}

// ComputeAdmissionBudgetPreview evaluates per-result and per-phase targets,
// pinned minimums, hard-window checks, and burst/fan-in budgets over an
// immutable BudgetNodeSnapshot with zero mutation.
func ComputeAdmissionBudgetPreview(node BudgetNodeSnapshot, req BudgetPreviewRequest) (BudgetPreview, error) {
	if req.ActiveOptionalTokens < 0 || req.ActiveMandatoryTokens < 0 ||
		req.IncomingOptionalTokens < 0 || req.IncomingMandatoryTokens < 0 || req.FanInCount < 0 {
		return BudgetPreview{}, fmt.Errorf("%w: budget preview inputs must be >= 0", ErrInvalidRecord)
	}
	if err := node.Headroom.Validate(); err != nil {
		return BudgetPreview{}, err
	}
	headroomTotal, err := node.Headroom.MandatoryTotal()
	if err != nil {
		return BudgetPreview{}, err
	}
	pinnedMin, err := node.Headroom.PinnedMinimum()
	if err != nil {
		return BudgetPreview{}, err
	}
	provReserve, err := node.Headroom.ProviderReserve()
	if err != nil {
		return BudgetPreview{}, err
	}

	fanIn := req.FanInCount
	if fanIn <= 0 {
		fanIn = 1
	}

	// Effective pinned minimum includes active mandatory working set + configured pinned floor.
	effectiveMandatory := max(pinnedMin, req.ActiveMandatoryTokens+node.Headroom.ToolSchemaTokens)
	totalMandatoryWithIncoming := effectiveMandatory + req.IncomingMandatoryTokens

	hardAvailForWorkingSet := int64(0)
	if node.HardWindowTokens > 0 {
		hardAvailForWorkingSet = max(0, node.HardWindowTokens-provReserve)
	}
	hardAvailOptional := max(0, hardAvailForWorkingSet-effectiveMandatory-req.ActiveOptionalTokens)

	// Check hard window overflow against mandatory non-truncatable material.
	if node.HardWindowTokens > 0 && totalMandatoryWithIncoming > hardAvailForWorkingSet {
		hl, err := NewBlockHardLimit(node.ScopeID, "", totalMandatoryWithIncoming+provReserve, node.HardWindowTokens,
			[]string{"pins", "tool_groups", "mandatory_obligations"})
		if err != nil {
			return BudgetPreview{}, err
		}
		return BudgetPreview{
			NodeID:                       node.NodeID,
			HardWindowTokens:             node.HardWindowTokens,
			ElasticTargetTokens:          node.ElasticTargetTokens,
			ReservedHeadroomTokens:       headroomTotal,
			PinnedMinimumTokens:          effectiveMandatory,
			PhaseAvailableOptionalTokens: 0,
			HardAvailableOptionalTokens:  0,
			PerResultTargetTokens:        0,
			PreferShorten:                true,
			HardLimitExceeded:            true,
			ShouldBlock:                  true,
			BlockHardLimit:               &hl,
			CursorAdvanceAllowed:         false,
		}, nil
	}

	elasticCap := node.ElasticTargetTokens
	if elasticCap <= 0 && node.HardWindowTokens > 0 {
		elasticCap = node.HardWindowTokens
	}
	elasticAvailForWorkingSet := max(0, elasticCap-provReserve)
	phaseAvailOptional := max(0, elasticAvailForWorkingSet-effectiveMandatory-req.ActiveOptionalTokens)

	// Divide remaining phase optional budget across concurrent fan-in items.
	perResultTarget := phaseAvailOptional / int64(fanIn)
	if perResultTarget == 0 && phaseAvailOptional > 0 {
		perResultTarget = 1
	}

	totalIncomingOptional := req.IncomingOptionalTokens * int64(fanIn)
	preferShorten := totalIncomingOptional > phaseAvailOptional ||
		(req.IncomingOptionalTokens > perResultTarget && perResultTarget > 0)

	return BudgetPreview{
		NodeID:                       node.NodeID,
		HardWindowTokens:             node.HardWindowTokens,
		ElasticTargetTokens:          node.ElasticTargetTokens,
		ReservedHeadroomTokens:       headroomTotal,
		PinnedMinimumTokens:          effectiveMandatory,
		PhaseAvailableOptionalTokens: phaseAvailOptional,
		HardAvailableOptionalTokens:  hardAvailOptional,
		PerResultTargetTokens:        perResultTarget,
		PreferShorten:                preferShorten,
		HardLimitExceeded:            false,
		ShouldBlock:                  false,
		BlockHardLimit:               nil,
		CursorAdvanceAllowed:         true,
	}, nil
}

// VerifyConservation audits all tree invariants: single-count subtree sums,
// child<=parent allowances, window monotonicity, borrow conservation, and
// zero verifier-reserve borrows by non-verifier nodes.
func (l *BudgetLedger) VerifyConservation() error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	var totalBorrowed, totalLent int64
	borrowerTotals := make(map[string]int64)
	donorTotals := make(map[string]int64)
	for _, lease := range l.borrows {
		if lease.Returned {
			continue
		}
		b := l.nodes[lease.BorrowerID]
		d := l.nodes[lease.DonorID]
		if b == nil || d == nil {
			return fmt.Errorf("%w: borrow %s references missing node", ErrInvalidRecord, lease.BorrowID)
		}
		if d.lane == BudgetLaneVerifier || d.cfg.Level == BudgetLevelVerifierReserve {
			return fmt.Errorf("%w: active borrow %s violates verifier reserve isolation", ErrAuthorityDenied, lease.BorrowID)
		}
		if b.lane == BudgetLaneVerifier && d.lane != BudgetLaneVerifier {
			return fmt.Errorf("%w: active borrow %s crosses verifier lane", ErrAuthorityDenied, lease.BorrowID)
		}
		borrowerTotals[lease.BorrowerID] += lease.Units
		donorTotals[lease.DonorID] += lease.Units
		totalBorrowed += lease.Units
		totalLent += lease.Units
	}
	if totalBorrowed != totalLent {
		return fmt.Errorf("%w: global borrow imbalance %d != %d", ErrInvalidRecord, totalBorrowed, totalLent)
	}

	for id, n := range l.nodes {
		if n.borrowedUnits != borrowerTotals[id] {
			return fmt.Errorf("%w: node %s borrowedUnits %d != active leases %d", ErrInvalidRecord, id, n.borrowedUnits, borrowerTotals[id])
		}
		if n.lentUnits != donorTotals[id] {
			return fmt.Errorf("%w: node %s lentUnits %d != active leases %d", ErrInvalidRecord, id, n.lentUnits, donorTotals[id])
		}
		var childAlloc, childSubtreeSpend int64
		for _, cid := range n.children {
			c := l.nodes[cid]
			if c == nil {
				return fmt.Errorf("%w: missing child %s", ErrInvalidRecord, cid)
			}
			if c.cfg.AllocatedUnits > n.cfg.AllocatedUnits {
				return fmt.Errorf("%w: child %s allocation %d > parent %s allocation %d", ErrBudgetExceeded, cid, c.cfg.AllocatedUnits, id, n.cfg.AllocatedUnits)
			}
			if n.cfg.HardWindowTokens > 0 && c.cfg.HardWindowTokens > n.cfg.HardWindowTokens {
				return fmt.Errorf("%w: child %s hard window %d > parent %s %d", ErrBudgetExceeded, cid, c.cfg.HardWindowTokens, id, n.cfg.HardWindowTokens)
			}
			if n.cfg.ElasticTargetTokens > 0 && c.cfg.ElasticTargetTokens > n.cfg.ElasticTargetTokens {
				return fmt.Errorf("%w: child %s elastic target %d > parent %s %d", ErrBudgetExceeded, cid, c.cfg.ElasticTargetTokens, id, n.cfg.ElasticTargetTokens)
			}
			childAlloc += c.cfg.AllocatedUnits
			childSubtreeSpend += c.subtreeSpentUnits
		}
		if childAlloc != n.childAllocatedSum {
			return fmt.Errorf("%w: node %s childAllocatedSum %d != actual %d", ErrInvalidRecord, id, n.childAllocatedSum, childAlloc)
		}
		if !l.hasOverrun && n.cfg.AllocatedUnits < n.childAllocatedSum {
			return fmt.Errorf("%w: node %s allocation %d < childAllocatedSum %d", ErrBudgetExceeded, id, n.cfg.AllocatedUnits, n.childAllocatedSum)
		}
		if n.directSpentUnits+childSubtreeSpend != n.subtreeSpentUnits {
			return fmt.Errorf("%w: node %s subtreeSpent %d != direct+children %d", ErrInvalidRecord, id, n.subtreeSpentUnits, n.directSpentUnits+childSubtreeSpend)
		}
		if n.effectiveAllowance() < n.directSpentUnits+n.reservedUnits+n.childAllocatedSum {
			if !l.hasOverrun {
				return fmt.Errorf("%w: node %s committed spend+reserves+children exceed allowance (%d < %d)",
					ErrBudgetExceeded, id, n.effectiveAllowance(), n.directSpentUnits+n.reservedUnits+n.childAllocatedSum)
			}
			if n.effectiveAllowance() < n.reservedUnits+n.childAllocatedSum {
				return fmt.Errorf("%w: node %s reservations+children exceed allowance", ErrBudgetExceeded, id)
			}
		}
	}
	return checkLocalWithinCaps(l.localCaps, l.localUsage, LocalResourceUsage{})
}

// NormalizeBudgetTokens reconciles provider token counters without
// double-counting cached input or thinking output tokens.
func NormalizeBudgetTokens(u UsageCounters) (inputTokens, outputTokens, totalTokens int64, err error) {
	if err := u.Validate(); err != nil {
		return 0, 0, 0, err
	}
	cacheSum, err := budgetAddInt64(u.CacheReadTokens, u.CacheWriteTokens)
	if err != nil {
		return 0, 0, 0, err
	}
	if u.TotalsIncludeCached {
		if u.InputTokens < cacheSum {
			return 0, 0, 0, fmt.Errorf("%w: input_tokens %d < cache tokens %d when totals_include_cached=true", ErrInvalidRecord, u.InputTokens, cacheSum)
		}
		if u.UncachedInputTokens > 0 && u.UncachedInputTokens != u.InputTokens-cacheSum {
			return 0, 0, 0, fmt.Errorf("%w: inconsistent uncached_input_tokens %d vs input_tokens-cache %d", ErrInvalidRecord, u.UncachedInputTokens, u.InputTokens-cacheSum)
		}
		inputTokens = u.InputTokens
	} else {
		if u.InputTokens > 0 && u.UncachedInputTokens > 0 && u.InputTokens != u.UncachedInputTokens {
			return 0, 0, 0, fmt.Errorf("%w: inconsistent input_tokens %d vs uncached_input_tokens %d when totals_include_cached=false", ErrInvalidRecord, u.InputTokens, u.UncachedInputTokens)
		}
		uncached := max(u.InputTokens, u.UncachedInputTokens)
		inputTokens, err = budgetAddInt64(uncached, cacheSum)
		if err != nil {
			return 0, 0, 0, err
		}
	}

	if u.TotalsIncludeThinking {
		if u.OutputTokens < u.ThinkingTokens {
			return 0, 0, 0, fmt.Errorf("%w: output_tokens %d < thinking_tokens %d when totals_include_thinking=true", ErrInvalidRecord, u.OutputTokens, u.ThinkingTokens)
		}
		outputTokens = u.OutputTokens
	} else {
		outputTokens, err = budgetAddInt64(u.OutputTokens, u.ThinkingTokens)
		if err != nil {
			return 0, 0, 0, err
		}
	}

	totalTokens, err = budgetAddInt64(inputTokens, outputTokens)
	if err != nil {
		return 0, 0, 0, err
	}
	return inputTokens, outputTokens, totalTokens, nil
}

func validateNodeConfigCore(cfg BudgetNodeConfig) error {
	if err := ValidateOpaqueToken("budget.node_id", cfg.NodeID, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("budget.scope_id", cfg.ScopeID, true); err != nil {
		return err
	}
	if !cfg.Level.Valid() {
		return fmt.Errorf("%w: invalid budget level %q", ErrInvalidRecord, cfg.Level)
	}
	if cfg.Metering != "" && !cfg.Metering.Valid() {
		return fmt.Errorf("%w: invalid metering_class %q", ErrInvalidRecord, cfg.Metering)
	}
	if cfg.AllocatedUnits < 0 || cfg.SoftBorrowLimit < 0 || cfg.MinReserveUnits < 0 ||
		cfg.HardWindowTokens < 0 || cfg.ElasticTargetTokens < 0 {
		return fmt.Errorf("%w: budget node numeric allowances must be >= 0", ErrInvalidRecord)
	}
	if cfg.HardWindowTokens > 0 && cfg.ElasticTargetTokens > cfg.HardWindowTokens {
		return fmt.Errorf("%w: elastic_target_tokens %d exceeds hard_window_tokens %d", ErrBudgetExceeded, cfg.ElasticTargetTokens, cfg.HardWindowTokens)
	}
	if err := cfg.Headroom.Validate(); err != nil {
		return err
	}
	if mand, err := cfg.Headroom.MandatoryTotal(); err != nil {
		return err
	} else if cfg.HardWindowTokens > 0 && mand > cfg.HardWindowTokens {
		return fmt.Errorf("%w: mandatory headroom %d exceeds hard_window_tokens %d", ErrBudgetExceeded, mand, cfg.HardWindowTokens)
	}
	return nil
}

func validParentChildLevels(parent, child BudgetLevel) bool {
	if parent == BudgetLevelRoot {
		return child == BudgetLevelCoordinator || child == BudgetLevelWorkerPool || child == BudgetLevelVerifierReserve
	}
	return child.Rank() > parent.Rank() && parent.Rank() >= 1
}

func deriveChildLane(parentLane BudgetLane, childLevel BudgetLevel) BudgetLane {
	switch childLevel {
	case BudgetLevelCoordinator:
		return BudgetLaneCoordinator
	case BudgetLevelWorkerPool:
		return BudgetLaneWorker
	case BudgetLevelVerifierReserve:
		return BudgetLaneVerifier
	default:
		return parentLane
	}
}

func budgetAddInt64(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, ErrOverflow
	}
	return a + b, nil
}
