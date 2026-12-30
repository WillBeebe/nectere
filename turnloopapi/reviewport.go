package turnloopapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

const defaultCoordinatorConvID = "conv-coord-turnloopapi"

// LocalSwarm describes an initialized local Nectere swarm ready for live
// Watch & Repair Port observation and conditional witness repair.
type LocalSwarm struct {
	SwarmID            string
	WorkerName         string
	WorkerConvID       string
	PrimaryWitness     string
	LostWitness        string
	ReplacementWitness string
	CoordinatorConvID  string
}

// ReviewHost wraps Nectere's real swarm.Manager and dedicated review-only HTTP
// Watch & Repair Port handlers backed by persistent files in dataDir.
type ReviewHost struct {
	dataDir string
	mgr     *swarm.Manager

	mu      sync.Mutex
	effects *reviewhttp.EffectStore
	nextID  uint64
	closers map[uint64]func()
	swarms  map[string]LocalSwarm
	closed  bool
}

// OpenReviewHost boots a real local Nectere swarm.Manager rooted at dataDir.
func OpenReviewHost(dataDir string) (*ReviewHost, error) {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return nil, errors.New("turnloopapi: dataDir is required")
	}
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		return nil, fmt.Errorf("turnloopapi: open swarm manager: %w", err)
	}
	return &ReviewHost{
		dataDir: dir,
		mgr:     mgr,
		closers: make(map[uint64]func()),
		swarms:  make(map[string]LocalSwarm),
	}, nil
}

// Close marks any created HTTP handlers closed and closes the underlying swarm.Manager.
func (h *ReviewHost) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	closers := h.closers
	h.closers = nil
	h.mu.Unlock()

	for _, closeFn := range closers {
		closeFn()
	}
	if h.mgr != nil {
		h.mgr.Close()
	}
	return nil
}

// ReviewPort returns Nectere's real disk-backed evnectere.ReviewPort.
func (h *ReviewHost) ReviewPort() evnectere.ReviewPort {
	if h == nil || h.mgr == nil {
		return nil
	}
	return h.mgr.ReviewPort()
}

// NewHTTPHandler constructs a dedicated authenticated review-only HTTP handler
// mounting only the five /api/review-port/* routes against this host's live
// swarm.Manager, wrapped with the shared security headers and guarded repair
// fence/budget middleware. Sibling handlers share one host-owned durable
// EffectStore (initialized once for h.dataDir) while keeping bearer token,
// allowlist, and close lifecycle independent. The returned close function is
// idempotent and does not close the host's swarm.Manager.
func (h *ReviewHost) NewHTTPHandler(bearerToken string, allowedPrincipals map[string][]string) (http.Handler, func(), error) {
	if h == nil || h.mgr == nil {
		return nil, nil, errors.New("turnloopapi: review host is nil")
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, nil, errors.New("turnloopapi: review host closed")
	}
	if h.effects == nil {
		h.effects = reviewhttp.NewEffectStore(h.dataDir, nil)
	}
	handler, rawClose := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
		Port:              h.mgr.ReviewPort(),
		BearerToken:       bearerToken,
		AllowedPrincipals: allowedPrincipals,
		ValidateToken: func(got string) bool {
			return reviewhttp.ValidateToken(got, bearerToken, "", time.Time{})
		},
		Effects: h.effects,
	})
	h.nextID++
	id := h.nextID
	var once sync.Once
	closeFn := func() {
		once.Do(func() {
			rawClose()
			h.mu.Lock()
			delete(h.closers, id)
			h.mu.Unlock()
		})
	}
	if h.closers == nil {
		h.closers = make(map[uint64]func())
	}
	h.closers[id] = rawClose
	h.mu.Unlock()
	return handler, closeFn, nil
}

// InitLocalSwarm initializes one real local Nectere swarm with a worker and
// cross-family witness/replacement verifiers ready for repairable review slots.
func (h *ReviewHost) InitLocalSwarm(ctx context.Context, title, purpose string) (LocalSwarm, error) {
	if h == nil || h.mgr == nil {
		return LocalSwarm{}, errors.New("turnloopapi: review host is nil")
	}
	if strings.TrimSpace(title) == "" {
		title = "Ada Live ReviewPort Swarm"
	}
	if strings.TrimSpace(purpose) == "" {
		purpose = "Verify authenticated Watch & Repair Port integration"
	}
	sw, err := h.mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             title,
		GoalPurpose:       purpose,
		CoordinatorConvID: defaultCoordinatorConvID,
		AutoSettle:        true,
	})
	if err != nil {
		return LocalSwarm{}, fmt.Errorf("turnloopapi: init swarm: %w", err)
	}
	w1, err := h.mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: defaultCoordinatorConvID,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Model:        "pro",
		Brief:        "local integration worker",
	})
	if err != nil {
		return LocalSwarm{}, fmt.Errorf("turnloopapi: spawn worker: %w", err)
	}
	vA, err := h.mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: defaultCoordinatorConvID,
		Name:         "ver-a",
		Role:         swarm.RoleVerifier,
		Model:        "opus-high",
		Brief:        "primary witness verifier",
		StartParked:  true,
	})
	if err != nil {
		return LocalSwarm{}, fmt.Errorf("turnloopapi: spawn ver-a: %w", err)
	}
	vB, err := h.mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: defaultCoordinatorConvID,
		Name:         "ver-b",
		Role:         swarm.RoleVerifier,
		Model:        "pro",
		Brief:        "secondary witness verifier",
		StartParked:  true,
	})
	if err != nil {
		return LocalSwarm{}, fmt.Errorf("turnloopapi: spawn ver-b: %w", err)
	}
	vC, err := h.mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: defaultCoordinatorConvID,
		Name:         "ver-c",
		Role:         swarm.RoleVerifier,
		Model:        "pro",
		Brief:        "replacement standby verifier",
		StartParked:  true,
	})
	if err != nil {
		return LocalSwarm{}, fmt.Errorf("turnloopapi: spawn ver-c: %w", err)
	}

	info := LocalSwarm{
		SwarmID:            sw.SwarmID,
		WorkerName:         w1.Name,
		WorkerConvID:       w1.ConversationID,
		PrimaryWitness:     vA.Name,
		LostWitness:        vB.Name,
		ReplacementWitness: vC.Name,
		CoordinatorConvID:  defaultCoordinatorConvID,
	}
	h.mu.Lock()
	h.swarms[sw.SwarmID] = info
	h.mu.Unlock()
	return info, nil
}

// CreateRepairableSlot creates, claims, reports, and marks one witness slot
// confirmed-lost in swarmID so callers can execute a real conditional
// RepairPendingSlot against Nectere's ReviewPort.
func (h *ReviewHost) CreateRepairableSlot(ctx context.Context, swarmID, taskName, deliverable, lossReason string) (evnectere.ReviewSlotProjection, error) {
	if h == nil || h.mgr == nil {
		return evnectere.ReviewSlotProjection{}, errors.New("turnloopapi: review host is nil")
	}
	h.mu.Lock()
	info, ok := h.swarms[swarmID]
	h.mu.Unlock()
	if !ok {
		return evnectere.ReviewSlotProjection{}, fmt.Errorf("turnloopapi: unknown local swarm %q", swarmID)
	}
	if strings.TrimSpace(taskName) == "" {
		return evnectere.ReviewSlotProjection{}, errors.New("turnloopapi: taskName is required")
	}
	if strings.TrimSpace(deliverable) == "" {
		deliverable = "deliverable for " + taskName
	}
	if strings.TrimSpace(lossReason) == "" {
		lossReason = "process_crashed"
	}

	if _, err := h.mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: info.CoordinatorConvID,
		Name:         taskName,
		Purpose:      "Live review port integration task " + taskName,
		Witnesses:    []string{info.PrimaryWitness, info.LostWitness},
	}); err != nil {
		return evnectere.ReviewSlotProjection{}, fmt.Errorf("turnloopapi: create task %q: %w", taskName, err)
	}
	if _, err := h.mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: info.CoordinatorConvID,
		TaskName:     taskName,
		Assignee:     info.WorkerName,
	}); err != nil {
		return evnectere.ReviewSlotProjection{}, fmt.Errorf("turnloopapi: claim task %q: %w", taskName, err)
	}
	if _, err := h.mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID:      swarmID,
		CallerConvID: info.WorkerConvID,
		TaskName:     taskName,
		Content:      deliverable,
	}); err != nil {
		return evnectere.ReviewSlotProjection{}, fmt.Errorf("turnloopapi: report work %q: %w", taskName, err)
	}
	if err := h.mgr.MarkReviewerConfirmedLoss(
		swarmID,
		taskName,
		info.LostWitness,
		lossReason,
		nex.TransitionReasonConfirmedTerminalLoss,
	); err != nil {
		return evnectere.ReviewSlotProjection{}, fmt.Errorf("turnloopapi: mark confirmed loss: %w", err)
	}

	snap, err := h.mgr.ReviewPort().SnapshotReviews(ctx, evnectere.ReviewScope{
		SwarmID:         swarmID,
		CallerPrincipal: "turnloopapi-setup",
	})
	if err != nil {
		return evnectere.ReviewSlotProjection{}, fmt.Errorf("turnloopapi: snapshot reviews: %w", err)
	}
	for _, sl := range snap.Slots {
		if sl.Subject.TaskName == taskName && sl.CurrentAssignment != nil && sl.CurrentAssignment.Reviewer.MemberName == info.LostWitness {
			return sl, nil
		}
	}
	return evnectere.ReviewSlotProjection{}, fmt.Errorf("turnloopapi: repairable slot not found for task %q", taskName)
}
