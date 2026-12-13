package backend

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

var ErrRegistryClosed = errors.New("swarm store registry closed")

type ResidencyDescriptor struct {
	SwarmID string
	Depth   int
	Options ShardedGoalStoreOptions
}

type RegistryOptions struct {
	PerSwarmCacheBytes, TotalCacheBytes int64
	Clock                               func() time.Time
}

// Registry owns resident handles, borrower lifetimes and cache scheduling. It
// never accepts an aggregate, Manager, or callback into aggregate state. Physical
// SQL pool ownership remains in StoreBackend and its ref-counted SwarmDBLease.
type Registry struct {
	backend                                          StoreBackend
	mu                                               sync.Mutex
	entries                                          map[string]*Residency
	closing                                          atomic.Bool
	scheduleMu                                       sync.Mutex
	asyncWG                                          sync.WaitGroup
	nexumCacheBytesPerSwarm, nexumTotalCacheCapBytes atomic.Int64
	rebalanceInFlight                                atomic.Bool
	rebalanceMu                                      sync.Mutex
	lastCacheTrimAt                                  time.Time
	cacheClockNow                                    func() time.Time
	storeCacheTracker                                atomic.Pointer[registryCacheTracker]
}

// Residency is a narrow store handle. Its descriptor is immutable after
// registration. Activity is a read-only monotonic clock projection supplied by
// the aggregate; it conveys no access to mutable swarm records.
type Residency struct {
	registry                     *Registry
	swarmID                      string
	depth                        int
	options                      ShardedGoalStoreOptions
	activity                     *atomic.Int64
	storesMu                     sync.Mutex
	stores                       *NexumStores
	storesLease                  *SwarmDBLease
	storesRefs                   int
	storesClosing, releaseOnIdle bool
	storesCapBytes               int64
	lastCheckedCacheBytes        atomic.Int64
}

type ResidencySnapshot struct {
	Resident               bool
	Borrowers              int
	Closing, ReleaseOnIdle bool
	CacheCapBytes          int64
}

func NewRegistry(b StoreBackend, opts RegistryOptions) *Registry {
	r := &Registry{backend: b, entries: make(map[string]*Residency), cacheClockNow: opts.Clock}
	r.nexumCacheBytesPerSwarm.Store(opts.PerSwarmCacheBytes)
	r.nexumTotalCacheCapBytes.Store(opts.TotalCacheBytes)
	return r
}
func cloneResidencyOptions(opts ShardedGoalStoreOptions) ShardedGoalStoreOptions {
	opts.Key = slices.Clone(opts.Key)
	if opts.Enabled != nil {
		enabled := *opts.Enabled
		opts.Enabled = &enabled
	}
	return opts
}
func (r *Registry) Register(desc ResidencyDescriptor, idle bool, activity *atomic.Int64) (*Residency, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing.Load() {
		return nil, ErrRegistryClosed
	}
	if desc.SwarmID == "" {
		return nil, errors.New("empty residency swarm ID")
	}
	if existing := r.entries[desc.SwarmID]; existing != nil {
		if existing.depth != desc.Depth || !reflect.DeepEqual(existing.options, desc.Options) || existing.activity != activity {
			return nil, fmt.Errorf("store residency descriptor changed for %q", desc.SwarmID)
		}
		return existing, nil
	}
	e := &Residency{registry: r, swarmID: desc.SwarmID, depth: desc.Depth, options: cloneResidencyOptions(desc.Options), activity: activity, releaseOnIdle: idle}
	r.entries[desc.SwarmID] = e
	return e, nil
}
func (r *Registry) PerSwarmCacheBytes() int64 { return r.nexumCacheBytesPerSwarm.Load() }
func (r *Registry) SetCachePolicy(perSwarm, total int64, clock func() time.Time) {
	r.rebalanceMu.Lock()
	defer r.rebalanceMu.Unlock()
	r.nexumCacheBytesPerSwarm.Store(perSwarm)
	r.nexumTotalCacheCapBytes.Store(total)
	if clock != nil {
		r.cacheClockNow = clock
	}
}
func (r *Registry) snapshotResidencies() []*Residency {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*Residency, 0, len(r.entries))
	for _, e := range r.entries {
		out = append(out, e)
	}
	return out
}
func (e *Residency) Snapshot() ResidencySnapshot {
	if e == nil {
		return ResidencySnapshot{}
	}
	e.storesMu.Lock()
	defer e.storesMu.Unlock()
	return ResidencySnapshot{e.stores != nil, e.storesRefs, e.storesClosing, e.releaseOnIdle, e.storesCapBytes}
}
func (e *Residency) InUse() bool { s := e.Snapshot(); return s.Resident || s.Borrowers > 0 }
func (e *Residency) lastActivity() int64 {
	if e.activity == nil {
		return 0
	}
	return e.activity.Load()
}

// Adopt transfers one prepared store/lease pair exactly once. Failed adoption
// leaves cleanup with the caller. Prepared transaction setup can therefore run
// before publication without giving an aggregate ownership of resident handles.
func (e *Residency) Adopt(stores *NexumStores, lease *SwarmDBLease) error {
	if e == nil || stores == nil {
		return errors.New("cannot adopt nil resident stores")
	}
	e.storesMu.Lock()
	defer e.storesMu.Unlock()
	if e.registry.closing.Load() {
		return ErrRegistryClosed
	}
	if e.stores != nil {
		return fmt.Errorf("stores for %q already resident", e.swarmID)
	}
	capBytes := e.registry.PerSwarmCacheBytes()
	if capBytes != 0 {
		ApplyNexumCacheBudget(stores, capBytes)
	}
	e.stores, e.storesLease, e.storesCapBytes = stores, lease, max(int64(0), capBytes)
	return nil
}
func (e *Residency) ensureResidentLocked() error {
	if e.registry.closing.Load() {
		return ErrRegistryClosed
	}
	if e.stores != nil {
		return nil
	}
	stores, lease, err := OpenStoresWithOptionsAtDepth(e.registry.backend, e.swarmID, e.depth, e.options)
	if err != nil {
		return err
	}
	capBytes := e.registry.PerSwarmCacheBytes()
	if capBytes != 0 {
		ApplyNexumCacheBudget(stores, capBytes)
	}
	e.stores, e.storesLease, e.storesCapBytes = stores, lease, max(int64(0), capBytes)
	return nil
}
func (e *Residency) EnsureResident() error {
	if e == nil {
		return errors.New("nil store residency")
	}
	e.storesMu.Lock()
	defer e.storesMu.Unlock()
	return e.ensureResidentLocked()
}
func (e *Residency) Acquire() (*NexumStores, *SwarmDBLease, func(), error) {
	if e == nil {
		return nil, nil, nil, errors.New("nil store residency")
	}
	e.storesMu.Lock()
	if err := e.ensureResidentLocked(); err != nil {
		e.storesMu.Unlock()
		return nil, nil, nil, err
	}
	e.storesRefs++
	stores, lease := e.stores, e.storesLease
	e.storesMu.Unlock()
	return stores, lease, e.releaseFn(stores, true, true), nil
}
func (e *Residency) TryAcquire() (*NexumStores, *SwarmDBLease, func(), bool) {
	if e == nil {
		return nil, nil, nil, false
	}
	e.storesMu.Lock()
	if e.stores == nil || e.registry.closing.Load() {
		e.storesMu.Unlock()
		return nil, nil, nil, false
	}
	e.storesRefs++
	stores, lease := e.stores, e.storesLease
	e.storesMu.Unlock()
	return stores, lease, e.releaseFn(stores, false, true), true
}

// Pin prevents historical snapshot eviction and idle DB teardown during hydrate
// I/O. Releasing this construction pin does not itself evict newly opened stores.
func (e *Residency) Pin() func() {
	if e == nil {
		return func() {}
	}
	e.storesMu.Lock()
	e.storesRefs++
	stores := e.stores
	e.storesMu.Unlock()
	return e.releaseFn(stores, false, false)
}
func (e *Residency) detachLocked() (*NexumStores, *SwarmDBLease) {
	stores, lease := e.stores, e.storesLease
	e.stores, e.storesLease, e.storesClosing, e.storesCapBytes = nil, nil, false, 0
	return stores, lease
}
func (e *Residency) closeDetached(stores *NexumStores, lease *SwarmDBLease) error {
	err := closeStoresLeaseAndRetireIfIdle(stores, lease)
	if prev := e.lastCheckedCacheBytes.Swap(0); prev != 0 {
		adjustRegistryCacheTotal(e.registry, -prev)
	}
	return err
}
func (e *Residency) releaseFn(stores *NexumStores, trigger, closeIdle bool) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			e.storesMu.Lock()
			if e.storesRefs > 0 {
				e.storesRefs--
			}
			closeNow := (e.storesClosing || (e.releaseOnIdle && closeIdle)) && e.storesRefs == 0
			if closeNow {
				closeStores, closeLease := e.detachLocked()
				_ = e.closeDetached(closeStores, closeLease)
				e.storesMu.Unlock()
				return
			}
			e.storesMu.Unlock()
			if trigger {
				e.registry.maybeTriggerCacheRebalance(e, stores)
			}
		})
	}
}
func (e *Residency) MarkClosing() error {
	if e == nil {
		return nil
	}
	e.storesMu.Lock()
	e.releaseOnIdle = true
	if e.storesRefs > 0 {
		e.storesClosing = true
		e.storesMu.Unlock()
		return nil
	}
	stores, lease := e.detachLocked()
	err := e.closeDetached(stores, lease)
	if lease == nil {
		if _, ok := e.registry.backend.(interface{ CloseIdleSwarmDB(string) error }); ok {
			err = cmp.Or(err, e.releaseIdleDBLocked())
		} else {
			err = cmp.Or(err, CloseSwarmDB(e.registry.backend, e.swarmID))
		}
	}
	e.storesMu.Unlock()
	return err
}
func (e *Residency) ReleaseIdleDB() error {
	if e == nil {
		return nil
	}
	e.storesMu.Lock()
	defer e.storesMu.Unlock()
	return e.releaseIdleDBLocked()
}

// AcquireProjectionLease binds temporary SQL operations to this residency's
// release policy without borrowing or initializing the Nexum stores themselves.
func (e *Residency) AcquireProjectionLease(provider DBProvider, swarmID string, depth int) (*SwarmDBLease, error) {
	if e == nil || e.swarmID != swarmID {
		return nil, errors.New("projection lease residency does not match swarm")
	}
	lease, err := provider.AcquireSwarmDB(swarmID, depth)
	if err != nil {
		return nil, err
	}
	lease.projectionResidency = e
	return lease, nil
}

func (e *Residency) releaseProjectionLease(lease *SwarmDBLease) error {
	e.storesMu.Lock()
	defer e.storesMu.Unlock()
	retireIfIdle := e.releaseOnIdle && e.stores == nil && e.storesRefs == 0
	// Release and idle retirement inspect this exact physical pool under one
	// backend lock; a concurrent reopen cannot redirect cleanup to a new pool.
	return lease.backend.releaseHandleWithPolicy(lease.handle, retireIfIdle)
}

func (e *Residency) releaseIdleDBLocked() error {
	if e.stores == nil && e.storesRefs == 0 {
		if closer, ok := e.registry.backend.(interface{ CloseIdleSwarmDB(string) error }); ok {
			return closer.CloseIdleSwarmDB(e.swarmID)
		}
	}
	return nil
}

// Stop drains cache work before aggregate flush/teardown; Close marks remaining
// resident leases for release but preserves outstanding borrowers until release.
func (r *Registry) Stop() {
	if r == nil {
		return
	}
	r.scheduleMu.Lock()
	r.closing.Store(true)
	r.scheduleMu.Unlock()
	r.asyncWG.Wait()
}
func (r *Registry) Close() error {
	if r == nil {
		return nil
	}
	r.Stop()
	var errs []error
	for _, e := range r.snapshotResidencies() {
		errs = append(errs, e.MarkClosing())
	}
	return errors.Join(errs...)
}
