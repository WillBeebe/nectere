package contextelastic

import (
	"errors"
	"fmt"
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
	r, err := TryF5BudgetLevelRank(fariUtf8(string(l), 32))
	if err != nil {
		return -1
	}
	return int(r)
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

func toFariHeadroom(h HeadroomReservation) F5HeadroomIn {
	return F5HeadroomIn{
		OutputTokens: h.OutputTokens, ReasoningTokens: h.ReasoningTokens,
		ToolSchemaTokens: h.ToolSchemaTokens, PinnedTokens: h.PinnedTokens, RecoveryTokens: h.RecoveryTokens,
	}
}

func fariHeadroomErr(o F5HeadroomTotalsOut) error {
	if o.ErrKind == "overflow" {
		return ErrOverflow
	}
	return fmt.Errorf("%w: headroom.%s must be >= 0", ErrInvalidRecord, o.ErrField)
}

// Validate checks that all reserved headroom components are >= 0 and sum without overflow.
func (h HeadroomReservation) Validate() error {
	o, err := TryF5HeadroomTotals(toFariHeadroom(h))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !o.Ok {
		return fariHeadroomErr(o)
	}
	return nil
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
	o, err := TryF5HeadroomTotals(toFariHeadroom(h))
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !o.Ok {
		return 0, fariHeadroomErr(o)
	}
	return o.MandatoryTotal, nil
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
	chk, err := TryF5CheckAllocateChild(F5AllocateChildIn{
		ChildLevel: fariUtf8(string(cfg.Level), 32), ChildAllocatedUnits: cfg.AllocatedUnits,
		ChildSoftBorrowLimit: cfg.SoftBorrowLimit, ChildMinReserveUnits: cfg.MinReserveUnits,
		ChildAllowLend: cfg.AllowLend, ChildHardWindowTokens: cfg.HardWindowTokens,
		ChildElasticTargetTokens: cfg.ElasticTargetTokens, ChildHeadroom: toFariHeadroom(cfg.Headroom),
		ParentLevel: fariUtf8(string(parent.cfg.Level), 32), ParentLane: fariUtf8(string(parent.lane), 32),
		ParentState: fariUtf8(string(parent.state), 32), ParentAllocatedUnits: parent.cfg.AllocatedUnits,
		ParentChildAllocatedSum: parent.childAllocatedSum, ParentRemainingAvailable: parent.remainingAvailable(),
		ParentHardWindowTokens: parent.cfg.HardWindowTokens, ParentElasticTargetTokens: parent.cfg.ElasticTargetTokens,
	})
	if err != nil {
		return BudgetNodeSnapshot{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !chk.Ok {
		switch chk.ErrKind {
		case "transition":
			return BudgetNodeSnapshot{}, fmt.Errorf("%w: parent node %q is %s", ErrInvalidTransition, parent.cfg.NodeID, parent.state)
		case "overflow":
			return BudgetNodeSnapshot{}, ErrOverflow
		case "invalid":
			return BudgetNodeSnapshot{}, fmt.Errorf("%w: %s", ErrInvalidRecord, chk.Message)
		default:
			return BudgetNodeSnapshot{}, fmt.Errorf("%w: %s (%d vs %d)", ErrBudgetExceeded, chk.Message, chk.ValA, chk.ValB)
		}
	}
	cfg.HardWindowTokens = chk.HardWindowTokens
	cfg.ElasticTargetTokens = chk.ElasticTargetTokens
	cfg.AllowLend = chk.AllowLend
	lane := BudgetLane(chk.Lane)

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
	fNodes, fBorrows, _, _, nodeIdx, _, gErr := l.packBudgetGraphLocked(false, "", borrowerID, donorID)
	if gErr != nil {
		return BorrowLease{}, gErr
	}
	bg, gErr := TryF5W4BudgetCheckBorrowGraph(fNodes, fBorrows, nodeIdx[borrowerID], nodeIdx[donorID])
	if gErr != nil {
		return BorrowLease{}, fmt.Errorf("%w: %v", ErrInvalidRecord, gErr)
	}
	chk, err := TryF5CheckBorrowSoft(F5BorrowSoftIn{
		BorrowerState: fariUtf8(string(borrower.state), 32), DonorState: fariUtf8(string(donor.state), 32),
		BorrowerLane: fariUtf8(string(borrower.lane), 32), DonorLane: fariUtf8(string(donor.lane), 32),
		DonorLevel: fariUtf8(string(donor.cfg.Level), 32), DonorAllowLend: donor.cfg.AllowLend,
		DonorIsDescendant: bg.DonorIsDescendant,
		CircularBorrow:    bg.CircularBorrow,
		BorrowerSoftLimit: borrower.cfg.SoftBorrowLimit, BorrowerBorrowed: borrower.borrowedUnits,
		DonorSpareCapacity: donor.spareSoftCapacity(), Units: units,
	})
	if err != nil {
		return BorrowLease{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !chk.Ok {
		return BorrowLease{}, ceF5Err(chk.ErrKind, chk.Message)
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

	borrower := l.nodes[lease.BorrowerID]
	retChk, err := TryF5CheckReturnBorrow(borrower.cfg.AllocatedUnits, borrower.borrowedUnits, lease.Units,
		borrower.directSpentUnits, borrower.childAllocatedSum, borrower.lentUnits, borrower.reservedUnits)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if retChk.F0 {
		return fmt.Errorf("%w: release active reservations on %q before returning borrow %q", ErrBudgetExceeded, borrower.cfg.NodeID, borrowID)
	}
	fNodes, fBorrows, nodeOrder, borrowOrder, _, borrowIdx, err := l.packBudgetGraphLocked(false, "", lease.BorrowerID, lease.DonorID)
	if err != nil {
		return err
	}
	out, err := TryF5W4BudgetReturnBorrow(fNodes, fBorrows, borrowIdx[borrowID], retChk.F1)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !out.Ok {
		return budgetW4Err(out)
	}
	l.applyBudgetMutationLocked(out, nodeOrder, borrowOrder)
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

	prev, seen := l.seenRequests[in.RequestID]
	var releasedReserve int64
	resOK := false
	if in.ReservationID != "" {
		releasedReserve, resOK = n.reservations[in.ReservationID]
	}
	sd, err := TryF5ComputeSpendDecision(F5SpendDecisionIn{
		InMetering: fariUtf8(string(in.Metering), 32), NodeMetering: fariUtf8(string(n.cfg.Metering), 32),
		InMeteringValid: in.Metering.Valid(), NodeMeteringValid: n.cfg.Metering.Valid(),
		TotalTokens: totalTok, ExtraUnits: in.ExtraUnits, SeenPrev: seen,
		PrevNodeMatches: seen && prev.NodeID == in.NodeID, PrevUnits: prev.DebitedUnits, PrevTotalTokens: prev.TotalTokens,
		NodeState: fariUtf8(string(n.state), 32), HasReservationId: in.ReservationID != "", ReservationFound: resOK,
		ReleasedReserve: releasedReserve, RemainingAvailable: n.remainingAvailable(), AllowOverrun: in.AllowOverrun,
	})
	if err != nil {
		return SpendReceipt{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !sd.Ok {
		return SpendReceipt{}, ceF5Err(sd.ErrKind, sd.ErrCode)
	}
	if sd.Duplicate {
		prev.Duplicate = true
		return prev, nil
	}
	units, overBudget := sd.Units, sd.OverBudget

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

	if _, ok := l.nodes[nodeID]; !ok {
		return fmt.Errorf("%w: node %q not found", ErrInvalidRecord, nodeID)
	}
	fNodes, fBorrows, nodeOrder, borrowOrder, nodeIdx, _, err := l.packBudgetGraphLocked(false, nodeID, nodeID)
	if err != nil {
		return err
	}
	out, err := TryF5W4BudgetCompleteNode(fNodes, fBorrows, nodeIdx[nodeID])
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !out.Ok {
		return budgetW4Err(out)
	}
	l.applyBudgetMutationLocked(out, nodeOrder, borrowOrder)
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
	fNodes, fBorrows, nodeOrder, borrowOrder, nodeIdx, _, err := l.packBudgetGraphLocked(true, nodeID, nodeID)
	if err != nil {
		return err
	}
	out, err := TryF5W4BudgetCloseSubtree(fNodes, fBorrows, nodeIdx[nodeID], budgetStateToCode(targetState), countRestart)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !out.Ok {
		return budgetW4Err(out)
	}
	l.applyBudgetMutationLocked(out, nodeOrder, borrowOrder)
	return nil
}

func budgetStateToCode(s BudgetNodeState) int64 {
	switch s {
	case BudgetNodeCompleted:
		return 1
	case BudgetNodeCanceled:
		return 2
	case BudgetNodeRestarted:
		return 3
	default:
		return 0
	}
}

func budgetCodeToState(c int64) BudgetNodeState {
	switch c {
	case 1:
		return BudgetNodeCompleted
	case 2:
		return BudgetNodeCanceled
	case 3:
		return BudgetNodeRestarted
	default:
		return BudgetNodeActive
	}
}

func budgetW4Err(out F5W4BudgetMutationOut) error {
	switch out.ErrKind {
	case "transition":
		return fmt.Errorf("%w: %s", ErrInvalidTransition, out.ErrMsg)
	case "policy":
		return fmt.Errorf("%w: %s", ErrPolicyDenied, out.ErrMsg)
	case "exceeded":
		return fmt.Errorf("%w: %s (%d)", ErrBudgetExceeded, out.ErrMsg, out.ErrVal)
	default:
		return fmt.Errorf("%w: %s", ErrInvalidRecord, out.ErrMsg)
	}
}

func (l *BudgetLedger) packBudgetGraphLocked(
	includeSubtree bool,
	childrenTargetID string,
	seeds ...string,
) (
	[]F5W4BudgetNodeState, []F5W4BorrowState, []*budgetNode, []*BorrowLease, map[string]int64, map[string]int64, error,
) {
	activeBorrowsCount := 0
	for _, b := range l.borrows {
		if !b.Returned {
			activeBorrowsCount++
		}
	}
	needSubset := len(l.nodes) > 512 || activeBorrowsCount > 512
	if !needSubset {
		for _, n := range l.nodes {
			if len(n.children) > 512 {
				needSubset = true
				break
			}
		}
	}

	var nodeIDs []string
	includeChildren := make(map[string]bool)
	if !needSubset {
		nodeIDs = make([]string, 0, len(l.nodes))
		for id, n := range l.nodes {
			nodeIDs = append(nodeIDs, id)
			if len(n.children) > 0 {
				includeChildren[id] = true
			}
		}
	} else {
		keep := make(map[string]bool)
		addWithAncestors := func(id string) {
			for cur := id; cur != "" && !keep[cur]; {
				n, ok := l.nodes[cur]
				if !ok {
					break
				}
				keep[cur] = true
				cur = n.cfg.ParentID
			}
		}
		for _, s := range seeds {
			addWithAncestors(s)
		}
		if childrenTargetID != "" {
			if includeSubtree {
				queue := []string{childrenTargetID}
				for len(queue) > 0 {
					cur := queue[0]
					queue = queue[1:]
					if includeChildren[cur] {
						continue
					}
					n, ok := l.nodes[cur]
					if !ok {
						continue
					}
					addWithAncestors(cur)
					includeChildren[cur] = true
					for _, cid := range n.children {
						if ch, ok := l.nodes[cid]; ok && ch.state == BudgetNodeActive {
							addWithAncestors(cid)
							queue = append(queue, cid)
						}
					}
				}
			} else if n, ok := l.nodes[childrenTargetID]; ok {
				addWithAncestors(childrenTargetID)
				includeChildren[childrenTargetID] = true
				for _, cid := range n.children {
					if ch, ok := l.nodes[cid]; ok && ch.state == BudgetNodeActive {
						keep[cid] = true
					}
				}
			}
		}
		changed := true
		for changed {
			changed = false
			for _, b := range l.borrows {
				if b.Returned {
					continue
				}
				if keep[b.BorrowerID] || keep[b.DonorID] {
					if !keep[b.BorrowerID] {
						addWithAncestors(b.BorrowerID)
						changed = true
					}
					if !keep[b.DonorID] {
						addWithAncestors(b.DonorID)
						changed = true
					}
				}
			}
		}
		nodeIDs = make([]string, 0, len(keep))
		for id := range keep {
			nodeIDs = append(nodeIDs, id)
		}
		if len(nodeIDs) > 512 {
			return nil, nil, nil, nil, nil, nil, fmt.Errorf("%w: active budget subgraph (%d) exceeds Fari capacity (512)", ErrInvalidRecord, len(nodeIDs))
		}
	}
	sort.Strings(nodeIDs)
	nodeIdx := make(map[string]int64, len(nodeIDs))
	nodeOrder := make([]*budgetNode, len(nodeIDs))
	for i, id := range nodeIDs {
		nodeIdx[id] = int64(i)
		nodeOrder[i] = l.nodes[id]
	}
	fNodes := make([]F5W4BudgetNodeState, len(nodeOrder))
	for i, n := range nodeOrder {
		pIdx := int64(-1)
		if n.cfg.ParentID != "" {
			if pi, ok := nodeIdx[n.cfg.ParentID]; ok {
				pIdx = pi
			}
		}
		var ch []int64
		if includeChildren[n.cfg.NodeID] {
			ch = make([]int64, 0, len(n.children))
			for _, cid := range n.children {
				ci, ok := nodeIdx[cid]
				if !ok {
					continue
				}
				if needSubset && l.nodes[cid].state != BudgetNodeActive {
					continue
				}
				ch = append(ch, ci)
			}
			if len(ch) > 512 {
				return nil, nil, nil, nil, nil, nil, fmt.Errorf("%w: node %s active children count %d exceeds Fari capacity (512)", ErrInvalidRecord, n.cfg.NodeID, len(ch))
			}
		}
		fNodes[i] = F5W4BudgetNodeState{
			NodeIdx: int64(i), ParentIdx: pIdx, IsRoot: n.cfg.Level == BudgetLevelRoot,
			StateCode: budgetStateToCode(n.state), AllocatedUnits: n.cfg.AllocatedUnits,
			DirectSpentUnits: n.directSpentUnits, ChildAllocatedSum: n.childAllocatedSum,
			LentUnits: n.lentUnits, BorrowedUnits: n.borrowedUnits, ReservedUnits: n.reservedUnits,
			RestartCount: int64(n.restartCount), Children: ch,
		}
	}
	borrowIDs := make([]string, 0, len(l.borrows))
	for id, b := range l.borrows {
		if b.Returned {
			continue
		}
		if _, bOk := nodeIdx[b.BorrowerID]; !bOk {
			continue
		}
		if _, dOk := nodeIdx[b.DonorID]; !dOk {
			continue
		}
		borrowIDs = append(borrowIDs, id)
	}
	sort.Strings(borrowIDs)
	if len(borrowIDs) > 512 {
		return nil, nil, nil, nil, nil, nil, fmt.Errorf("%w: active borrow subgraph (%d) exceeds Fari capacity (512)", ErrInvalidRecord, len(borrowIDs))
	}
	borrowIdx := make(map[string]int64, len(borrowIDs))
	borrowOrder := make([]*BorrowLease, len(borrowIDs))
	fBorrows := make([]F5W4BorrowState, len(borrowIDs))
	for i, id := range borrowIDs {
		borrowIdx[id] = int64(i)
		b := l.borrows[id]
		borrowOrder[i] = b
		fBorrows[i] = F5W4BorrowState{
			BorrowerIdx: nodeIdx[b.BorrowerID], DonorIdx: nodeIdx[b.DonorID],
			Units: b.Units, Returned: b.Returned,
		}
	}
	return fNodes, fBorrows, nodeOrder, borrowOrder, nodeIdx, borrowIdx, nil
}

func (l *BudgetLedger) applyBudgetMutationLocked(out F5W4BudgetMutationOut, nodeOrder []*budgetNode, borrowOrder []*BorrowLease) {
	for i, ns := range out.Nodes {
		n := nodeOrder[i]
		n.state = budgetCodeToState(ns.StateCode)
		n.cfg.AllocatedUnits = ns.AllocatedUnits
		n.childAllocatedSum = ns.ChildAllocatedSum
		n.lentUnits = ns.LentUnits
		n.borrowedUnits = ns.BorrowedUnits
		n.reservedUnits = ns.ReservedUnits
		n.restartCount = int(ns.RestartCount)
		if ns.ClearReservations {
			clear(n.reservations)
		}
	}
	for i, bs := range out.Borrows {
		borrowOrder[i].Units = bs.Units
		borrowOrder[i].Returned = bs.Returned
	}
	l.revision += uint64(out.RevDelta)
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
	out, err := TryF5CheckLocalWithinCaps(
		F5LocalCapsIn{MaxCpuMillis: caps.MaxCPUMillis, MaxMemoryBytes: caps.MaxMemoryBytes, MaxBackingStoreBytes: caps.MaxBackingStoreBytes},
		F5LocalUsageIn{CpuMillis: used.CPUMillis, MemoryBytes: used.MemoryBytes, BackingStoreBytes: used.BackingStoreBytes},
		F5LocalUsageIn{CpuMillis: delta.CPUMillis, MemoryBytes: delta.MemoryBytes, BackingStoreBytes: delta.BackingStoreBytes},
	)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrBudgetExceeded, err)
	}
	if !out.Ok {
		return fmt.Errorf("%w: %s %d > cap %d", ErrBudgetExceeded, out.Message, out.ValA, out.ValB)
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
	o, err := TryF5ComputeAdmissionBudgetPreview(F5BudgetPreviewIn{
		HardWindowTokens: node.HardWindowTokens, ElasticTargetTokens: node.ElasticTargetTokens,
		Headroom: toFariHeadroom(node.Headroom), ActiveOptionalTokens: req.ActiveOptionalTokens,
		ActiveMandatoryTokens: req.ActiveMandatoryTokens, IncomingOptionalTokens: req.IncomingOptionalTokens,
		IncomingMandatoryTokens: req.IncomingMandatoryTokens, FanInCount: int64(req.FanInCount),
	})
	if err != nil {
		return BudgetPreview{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !o.Ok {
		if o.ErrKind == "overflow" {
			return BudgetPreview{}, ErrOverflow
		}
		return BudgetPreview{}, fmt.Errorf("%w: invalid budget preview (%s)", ErrInvalidRecord, o.ErrField)
	}
	var hlPtr *BlockHardLimit
	if o.HardLimitExceeded {
		hl, err := NewBlockHardLimit(node.ScopeID, "", o.HardLimitNeededTokens, node.HardWindowTokens,
			[]string{"pins", "tool_groups", "mandatory_obligations"})
		if err != nil {
			return BudgetPreview{}, err
		}
		hlPtr = &hl
	}
	return BudgetPreview{
		NodeID: node.NodeID, HardWindowTokens: node.HardWindowTokens, ElasticTargetTokens: node.ElasticTargetTokens,
		ReservedHeadroomTokens: o.ReservedHeadroomTokens, PinnedMinimumTokens: o.PinnedMinimumTokens,
		PhaseAvailableOptionalTokens: o.PhaseAvailableOptionalTokens, HardAvailableOptionalTokens: o.HardAvailableOptionalTokens,
		PerResultTargetTokens: o.PerResultTargetTokens, PreferShorten: o.PreferShorten,
		HardLimitExceeded: o.HardLimitExceeded, ShouldBlock: o.ShouldBlock,
		BlockHardLimit: hlPtr, CursorAdvanceAllowed: o.CursorAdvanceAllowed,
	}, nil
}

// VerifyConservation audits all tree invariants: single-count subtree sums,
// child<=parent allowances, window monotonicity, borrow conservation, and
// zero verifier-reserve borrows by non-verifier nodes.
func conservOutErr(out F5BudgetErrOut) error {
	switch out.ErrKind {
	case "authority":
		return fmt.Errorf("%w: %s", ErrAuthorityDenied, out.Message)
	case "exceeded":
		return fmt.Errorf("%w: %s (%d vs %d)", ErrBudgetExceeded, out.Message, out.ValA, out.ValB)
	default:
		return fmt.Errorf("%w: %s (%d vs %d)", ErrInvalidRecord, out.Message, out.ValA, out.ValB)
	}
}

func (l *BudgetLedger) VerifyConservation() error {
	l.mu.RLock()
	defer l.mu.RUnlock()

	maxChildren := 0
	for _, n := range l.nodes {
		if len(n.children) > maxChildren {
			maxChildren = len(n.children)
		}
	}
	activeBorrows := make([]*BorrowLease, 0, len(l.borrows))
	for _, lease := range l.borrows {
		if !lease.Returned {
			activeBorrows = append(activeBorrows, lease)
		}
	}

	localCapsIn := F5LocalCapsIn{MaxCpuMillis: l.localCaps.MaxCPUMillis, MaxMemoryBytes: l.localCaps.MaxMemoryBytes, MaxBackingStoreBytes: l.localCaps.MaxBackingStoreBytes}
	localUsageIn := F5LocalUsageIn{CpuMillis: l.localUsage.CPUMillis, MemoryBytes: l.localUsage.MemoryBytes, BackingStoreBytes: l.localUsage.BackingStoreBytes}

	if len(l.nodes) <= 512 && len(activeBorrows) <= 512 && maxChildren <= 128 {
		nodes := make([]F5ConservNodeIn, 0, len(l.nodes))
		for _, n := range l.nodes {
			nodes = append(nodes, F5ConservNodeIn{
				NodeId: fariUtf8(n.cfg.NodeID, 128), ParentId: fariUtf8(n.cfg.ParentID, 128),
				Level: fariUtf8(string(n.cfg.Level), 32), Lane: fariUtf8(string(n.lane), 32),
				AllocatedUnits: n.cfg.AllocatedUnits, HardWindowTokens: n.cfg.HardWindowTokens,
				ElasticTargetTokens: n.cfg.ElasticTargetTokens, DirectSpentUnits: n.directSpentUnits,
				SubtreeSpentUnits: n.subtreeSpentUnits, ReservedUnits: n.reservedUnits,
				BorrowedUnits: n.borrowedUnits, LentUnits: n.lentUnits, ChildAllocatedSum: n.childAllocatedSum,
				Children: fariUtf8Slice(n.children, 128, 128),
			})
		}
		borrows := make([]F5ConservBorrowIn, 0, len(activeBorrows))
		for _, lease := range activeBorrows {
			borrows = append(borrows, F5ConservBorrowIn{
				BorrowId: fariUtf8(lease.BorrowID, 128), BorrowerId: fariUtf8(lease.BorrowerID, 128),
				DonorId: fariUtf8(lease.DonorID, 128), Units: lease.Units, Returned: lease.Returned,
			})
		}
		out, err := TryF5VerifyConservationTree(nodes, borrows, l.hasOverrun, localCapsIn, localUsageIn)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
		}
		if !out.Ok {
			return conservOutErr(out)
		}
		return nil
	}

	nodeIDs := make([]string, 0, len(l.nodes))
	fNodesByID := make(map[string]F5ConservNodeIn, len(l.nodes))
	for id, n := range l.nodes {
		nodeIDs = append(nodeIDs, id)
		fNodesByID[id] = F5ConservNodeIn{
			NodeId: fariUtf8(n.cfg.NodeID, 128), ParentId: fariUtf8(n.cfg.ParentID, 128),
			Level: fariUtf8(string(n.cfg.Level), 32), Lane: fariUtf8(string(n.lane), 32),
			AllocatedUnits: n.cfg.AllocatedUnits, HardWindowTokens: n.cfg.HardWindowTokens,
			ElasticTargetTokens: n.cfg.ElasticTargetTokens, DirectSpentUnits: n.directSpentUnits,
			SubtreeSpentUnits: n.subtreeSpentUnits, ReservedUnits: n.reservedUnits,
			BorrowedUnits: n.borrowedUnits, LentUnits: n.lentUnits, ChildAllocatedSum: n.childAllocatedSum,
		}
	}
	sort.Strings(nodeIDs)

	bTotals := make(map[string]int64, len(l.nodes))
	dTotals := make(map[string]int64, len(l.nodes))
	for _, lease := range activeBorrows {
		bNode, bOk := fNodesByID[lease.BorrowerID]
		dNode, dOk := fNodesByID[lease.DonorID]
		if !bOk || !dOk {
			return fmt.Errorf("%w: borrow references missing node: %s", ErrInvalidRecord, lease.BorrowID)
		}
		fb := F5ConservBorrowIn{
			BorrowId: fariUtf8(lease.BorrowID, 128), BorrowerId: fariUtf8(lease.BorrowerID, 128),
			DonorId: fariUtf8(lease.DonorID, 128), Units: lease.Units, Returned: lease.Returned,
		}
		out, err := TryF5VerifyConservationBorrowEntry(fb, bNode, dNode)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
		}
		if !out.Ok {
			return conservOutErr(out)
		}
		bTotals[lease.BorrowerID] += lease.Units
		dTotals[lease.DonorID] += lease.Units
	}

	for _, id := range nodeIDs {
		n := l.nodes[id]
		fn := fNodesByID[id]
		var sumCAlloc, sumCSpent int64
		for off := 0; off < len(n.children); off += 128 {
			end := min(len(n.children), off+128)
			chunk := make([]F5ConservNodeIn, 0, end-off)
			for _, cid := range n.children[off:end] {
				cn, ok := fNodesByID[cid]
				if !ok {
					return fmt.Errorf("%w: missing child %s", ErrInvalidRecord, cid)
				}
				chunk = append(chunk, cn)
			}
			chOut, err := TryF5VerifyConservationChildChunk(fn, chunk)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
			}
			if !chOut.Err.Ok {
				return conservOutErr(chOut.Err)
			}
			sumCAlloc += chOut.SumAlloc
			sumCSpent += chOut.SumSpent
		}
		selfOut, err := TryF5VerifyConservationNodeSelf(fn, bTotals[id], dTotals[id], sumCAlloc, sumCSpent, l.hasOverrun)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
		}
		if !selfOut.Ok {
			return conservOutErr(selfOut)
		}
	}

	capOut, err := TryF5CheckLocalWithinCaps(localCapsIn, localUsageIn, F5LocalUsageIn{})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !capOut.Ok {
		return conservOutErr(capOut)
	}
	return nil
}

// NormalizeBudgetTokens reconciles provider token counters without
// double-counting cached input or thinking output tokens.
func NormalizeBudgetTokens(u UsageCounters) (inputTokens, outputTokens, totalTokens int64, err error) {
	if err := u.Validate(); err != nil {
		return 0, 0, 0, err
	}
	o, ferr := TryF5NormalizeBudgetTokens(F5BudgetUsageIn{
		InputTokens: u.InputTokens, UncachedInputTokens: u.UncachedInputTokens,
		CacheReadTokens: u.CacheReadTokens, CacheWriteTokens: u.CacheWriteTokens,
		OutputTokens: u.OutputTokens, ThinkingTokens: u.ThinkingTokens,
		TotalsIncludeCached: u.TotalsIncludeCached, TotalsIncludeThinking: u.TotalsIncludeThinking,
	})
	if ferr != nil {
		return 0, 0, 0, fmt.Errorf("%w: %v", ErrInvalidRecord, ferr)
	}
	if !o.Ok {
		if o.ErrKind == "overflow" {
			return 0, 0, 0, ErrOverflow
		}
		return 0, 0, 0, fmt.Errorf("%w: %s (%d vs %d)", ErrInvalidRecord, o.Message, o.ValA, o.ValB)
	}
	return o.InputTokens, o.OutputTokens, o.TotalTokens, nil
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
	ok, err := TryF5ValidParentChildLevels(fariUtf8(string(parent), 32), fariUtf8(string(child), 32))
	return err == nil && ok
}

func deriveChildLane(parentLane BudgetLane, childLevel BudgetLevel) BudgetLane {
	l, err := TryF5DeriveChildLane(fariUtf8(string(parentLane), 32), fariUtf8(string(childLevel), 32))
	if err != nil {
		return parentLane
	}
	return BudgetLane(l)
}

func budgetAddInt64(a, b int64) (int64, error) {
	r, err := TryF5BudgetAddI64(a, b)
	if err != nil || !r.Ok {
		return 0, ErrOverflow
	}
	return r.Val, nil
}
