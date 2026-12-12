package resources

import (
	"fmt"
	"sync"
)

// Scope binds a provisional allocation to one task generation and operation.
// Operation must be unique within the task generation, including failed retries.
type Scope struct {
	SwarmID, TaskName     string
	Generation, Operation uint64
}

func (s Scope) key() string { return fmt.Sprintf("%s:g%d:op%d", s.TaskName, s.Generation, s.Operation) }

type AdmissionStage string

const (
	AdmissionTree   AdmissionStage = "tree"
	AdmissionHost   AdmissionStage = "host"
	AdmissionBucket AdmissionStage = "bucket"
	AdmissionFamily AdmissionStage = "family"
)

type AdmissionError struct{ Stage AdmissionStage }

func (e *AdmissionError) Error() string { return string(e.Stage) + " admission capacity unavailable" }

// ExecutionReservation holds the existing tree-then-host acquisition sequence.
// Release is idempotent and releases exactly the scope captured at acquisition.
type ExecutionReservation struct {
	once           sync.Once
	scope          Scope
	conversationID string
	root           *RootResources
	host           *HostActive
}

func ReserveExecution(scope Scope, conversationID string, root *RootResources, host *HostActive, hostLimit int) (*ExecutionReservation, error) {
	r := &ExecutionReservation{scope: scope, conversationID: conversationID}
	if root != nil {
		if !root.TryAcquireConcurrentActive(scope.SwarmID, conversationID, scope.key()) {
			return nil, &AdmissionError{AdmissionTree}
		}
		r.root = root
	}
	if host != nil {
		if !host.TryAcquire(scope.SwarmID, conversationID, scope.key(), hostLimit) {
			r.Release()
			return nil, &AdmissionError{AdmissionHost}
		}
		r.host = host
	}
	return r, nil
}
func (r *ExecutionReservation) Release() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		if r.host != nil {
			r.host.Release(r.scope.SwarmID, r.conversationID, r.scope.key())
		}
		if r.root != nil {
			r.root.ReleaseConcurrentActive(r.scope.SwarmID, r.conversationID, r.scope.key())
		}
	})
}

// QuotaReservation preserves the bucket-then-family acquisition order. It owns
// only its allocation, never controller counters or aggregate state.
type QuotaReservation struct {
	mu               sync.Mutex
	released, had429 bool
	bucketID, family string
	buckets          *BucketAdmission
	families         *FamilyAdmission
}

func ReserveQuota(bucketID, family string, verifier bool, buckets *BucketAdmission, families *FamilyAdmission) (*QuotaReservation, error) {
	r := &QuotaReservation{bucketID: bucketID, family: family}
	if bucketID != "" && buckets != nil {
		if !buckets.TryAcquire(bucketID, verifier) {
			return nil, &AdmissionError{AdmissionBucket}
		}
		r.buckets = buckets
	}
	if family != "" && families != nil {
		if !families.TryAcquire(family) {
			r.Release(false)
			return nil, &AdmissionError{AdmissionFamily}
		}
		r.families = families
	}
	return r, nil
}
func (r *QuotaReservation) Mark429() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if !r.released {
		r.had429 = true
	}
	r.mu.Unlock()
}
func (r *QuotaReservation) Release(was429 bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.released {
		r.mu.Unlock()
		return
	}
	r.released = true
	was429 = was429 || r.had429
	r.mu.Unlock()
	if r.families != nil {
		r.families.Release(r.family, was429)
	}
	if r.buckets != nil {
		r.buckets.ReleaseBucket(r.bucketID, was429)
	}
}

// RestoreExecution reconstructs independently admitted tree and host references
// during startup, retaining the pre-extraction best-effort restoration policy.
func RestoreExecution(scope Scope, conversationID string, root *RootResources, host *HostActive, hostLimit int) *ExecutionReservation {
	r := &ExecutionReservation{scope: scope, conversationID: conversationID}
	if root != nil && root.TryAcquireConcurrentActive(scope.SwarmID, conversationID, scope.key()) {
		r.root = root
	}
	if host != nil && host.TryAcquire(scope.SwarmID, conversationID, scope.key(), hostLimit) {
		r.host = host
	}
	return r
}

type taskKey struct{ swarm, task string }
type taskReservations struct {
	generation uint64
	execution  *ExecutionReservation
	quota      *QuotaReservation
}

// TaskReservations is the sole transient task allocation registry. It owns
// reservation objects; the underlying host/tree/AIMD owners own their counters.
type TaskReservations struct {
	mu    sync.Mutex
	tasks map[taskKey]taskReservations
}

func NewTaskReservations() *TaskReservations {
	return &TaskReservations{tasks: make(map[taskKey]taskReservations)}
}
func (r *TaskReservations) SetExecution(scope Scope, allocation *ExecutionReservation) {
	if r == nil || allocation == nil {
		return
	}
	r.set(scope, allocation, nil)
}
func (r *TaskReservations) SetQuota(scope Scope, allocation *QuotaReservation) {
	if r == nil || allocation == nil {
		return
	}
	r.set(scope, nil, allocation)
}
func (r *TaskReservations) set(scope Scope, execution *ExecutionReservation, quota *QuotaReservation) {
	key := taskKey{scope.SwarmID, scope.TaskName}
	r.mu.Lock()
	old := r.tasks[key]
	if old.generation > scope.Generation {
		r.mu.Unlock()
		execution.Release()
		quota.Release(false)
		return
	}
	next := old
	if old.generation != scope.Generation {
		next = taskReservations{generation: scope.Generation}
	}
	if execution != nil {
		next.execution = execution
	}
	if quota != nil {
		next.quota = quota
	}
	r.tasks[key] = next
	r.mu.Unlock()
	if old.execution != nil && old.execution != next.execution {
		old.execution.Release()
	}
	if old.quota != nil && old.quota != next.quota {
		old.quota.Release(false)
	}
}
func (r *TaskReservations) ReleaseExecution(swarm, task string, generation uint64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	key := taskKey{swarm, task}
	entry, ok := r.tasks[key]
	var allocation *ExecutionReservation
	if ok && entry.generation == generation {
		allocation = entry.execution
		entry.execution = nil
		if entry.quota == nil {
			delete(r.tasks, key)
		} else {
			r.tasks[key] = entry
		}
	}
	r.mu.Unlock()
	allocation.Release()
}
func (r *TaskReservations) ReleaseQuota(swarm, task string, generation uint64, was429 bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	key := taskKey{swarm, task}
	entry, ok := r.tasks[key]
	var allocation *QuotaReservation
	if ok && entry.generation == generation {
		allocation = entry.quota
		entry.quota = nil
		if entry.execution == nil {
			delete(r.tasks, key)
		} else {
			r.tasks[key] = entry
		}
	}
	r.mu.Unlock()
	allocation.Release(was429)
}
func (r *TaskReservations) Mark429(swarm, task string, generation uint64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	entry, ok := r.tasks[taskKey{swarm, task}]
	if ok && entry.generation == generation {
		entry.quota.Mark429()
	}
	r.mu.Unlock()
}
func (r *TaskReservations) ReleaseSwarm(swarm string) {
	if r == nil {
		return
	}
	var released []taskReservations
	r.mu.Lock()
	for key, entry := range r.tasks {
		if key.swarm == swarm {
			released = append(released, entry)
			delete(r.tasks, key)
		}
	}
	r.mu.Unlock()
	for _, entry := range released {
		entry.execution.Release()
		entry.quota.Release(false)
	}
}
