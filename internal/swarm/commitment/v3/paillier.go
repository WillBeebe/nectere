package v3

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultPaillierKeyPoolSize = 8
	minPaillierKeyPoolSize     = 1
	maxPaillierKeyPoolSize     = 8
)

var defaultPaillierKeygenConcurrency = min(4, max(2, runtime.GOMAXPROCS(0)/2))

// PaillierKeyPoolStats reports the runtime state of a Paillier key pre-warm pool.
type PaillierKeyPoolStats struct {
	Capacity            int `json:"capacity"`
	Available           int `json:"available"`
	InFlight            int `json:"in_flight"`
	MaxConcurrentKeygen int `json:"max_concurrent_keygen"`
}

// PaillierKeyPoolSizeFromEnv reads NECTERE_PAILLIER_KEY_POOL_SIZE (default 8,
// clamped to [1, 8]) to size the pre-warmed 3072-bit Paillier key pool.
func PaillierKeyPoolSizeFromEnv() int {
	raw := strings.TrimSpace(os.Getenv("NECTERE_PAILLIER_KEY_POOL_SIZE"))
	if raw == "" {
		return defaultPaillierKeyPoolSize
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return defaultPaillierKeyPoolSize
	}
	return clampPaillierPoolSize(n)
}

func clampPaillierPoolSize(n int) int {
	in := DefaultDecidePaillierPoolSizeInput()
	if n > 0 {
		in.Size = uint64(n)
	}
	res, err := DecidePaillierPoolSize(in)
	if err != nil {
		return defaultPaillierKeyPoolSize
	}
	v, convErr := strconv.Atoi(res)
	if convErr != nil {
		return defaultPaillierKeyPoolSize
	}
	return v
}

// PaillierKeyPool provides a configurable 4..8 key asynchronous pre-generator for
// 3072-bit Paillier SealedTallyKeys backed by a bounded concurrent keygen semaphore
// so startup stays light while concurrent sealed Accords acquire keys in <1ms.
type PaillierKeyPool struct {
	ch       chan *nex.SealedTallyKey
	sem      chan struct{}
	capacity int
	refillMu sync.Mutex
	inFlight int
	keygenFn func() (*nex.SealedTallyKey, error)
}

func NewPaillierKeyPool(size, maxConcurrent int) *PaillierKeyPool {
	capSize := clampPaillierPoolSize(size)
	if size <= 0 {
		capSize = defaultPaillierKeyPoolSize
	}
	conc := maxConcurrent
	if conc <= 0 {
		conc = defaultPaillierKeygenConcurrency
	}
	if conc > capSize {
		conc = capSize
	}
	return &PaillierKeyPool{
		ch:       make(chan *nex.SealedTallyKey, capSize),
		sem:      make(chan struct{}, conc),
		capacity: capSize,
	}
}

var (
	defaultPaillierPoolMu sync.RWMutex
	defaultPaillierPool   *PaillierKeyPool
)

func DefaultPaillierPool() *PaillierKeyPool {
	defaultPaillierPoolMu.RLock()
	p := defaultPaillierPool
	defaultPaillierPoolMu.RUnlock()
	if p != nil {
		return p
	}
	defaultPaillierPoolMu.Lock()
	defer defaultPaillierPoolMu.Unlock()
	if defaultPaillierPool == nil {
		defaultPaillierPool = NewPaillierKeyPool(PaillierKeyPoolSizeFromEnv(), defaultPaillierKeygenConcurrency)
	}
	return defaultPaillierPool
}

// ConfigurePaillierKeyPool replaces the process-default Paillier key pool with
// a freshly sized pool (clamped to 1..8) and returns its effective capacity.
func ConfigurePaillierKeyPool(size int) int {
	p := NewPaillierKeyPool(size, defaultPaillierKeygenConcurrency)
	defaultPaillierPoolMu.Lock()
	defaultPaillierPool = p
	defaultPaillierPoolMu.Unlock()
	return p.capacity
}

// DefaultPaillierKeyPoolStats returns a live snapshot of the default Paillier key pool.
func DefaultPaillierKeyPoolStats() PaillierKeyPoolStats {
	return DefaultPaillierPool().Stats()
}

// WarmPaillierKeyPool triggers asynchronous pre-generation of up to pool capacity
// (default 8, configurable 1..8 via NECTERE_PAILLIER_KEY_POOL_SIZE) 3072-bit
// Paillier SealedTallyKeys and, outside unit-test binaries, pre-warms common
// (3072, 2, 3) threshold DKG keys under bounded concurrency.
func WarmPaillierKeyPool() {
	DefaultPaillierPool().Warm()
	if !testing.Testing() {
		WarmThresholdKeyPool(3072, 2, 3, 2)
	}
}

func (p *PaillierKeyPool) ensureInitLocked() (int, chan struct{}) {
	if p.capacity <= 0 {
		if c := cap(p.ch); c > 0 {
			p.capacity = c
		} else {
			p.capacity = defaultPaillierKeyPoolSize
			p.ch = make(chan *nex.SealedTallyKey, p.capacity)
		}
	}
	if p.sem == nil {
		conc := defaultPaillierKeygenConcurrency
		if conc > p.capacity {
			conc = p.capacity
		}
		if conc < 1 {
			conc = 1
		}
		p.sem = make(chan struct{}, conc)
	}
	return p.capacity, p.sem
}

func (p *PaillierKeyPool) Stats() PaillierKeyPoolStats {
	p.refillMu.Lock()
	capSize, sem := p.ensureInitLocked()
	inFlight := p.inFlight
	p.refillMu.Unlock()
	return PaillierKeyPoolStats{
		Capacity:            capSize,
		Available:           len(p.ch),
		InFlight:            inFlight,
		MaxConcurrentKeygen: cap(sem),
	}
}

func (p *PaillierKeyPool) generateKeyWithTelemetry() (*nex.SealedTallyKey, error) {
	start := time.Now()
	var (
		tk  *nex.SealedTallyKey
		err error
	)
	if p.keygenFn != nil {
		tk, err = p.keygenFn()
	} else {
		tk, err = nex.NewSealedTallyKeyWithProvider(nex.HEProviderIDReferenceMathBig, 3072, false)
	}
	if err == nil && tk != nil {
		telemetry.Default().Nexum.ObservePaillierKeygen(time.Since(start))
	}
	return tk, err
}

func (p *PaillierKeyPool) Warm() {
	p.refillMu.Lock()
	capSize, sem := p.ensureInitLocked()
	needed := capSize - len(p.ch) - p.inFlight
	if needed <= 0 {
		p.refillMu.Unlock()
		return
	}
	p.inFlight += needed
	p.refillMu.Unlock()

	for i := 0; i < needed; i++ {
		go func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			defer func() {
				p.refillMu.Lock()
				p.inFlight--
				p.refillMu.Unlock()
			}()
			tk, err := p.generateKeyWithTelemetry()
			if err == nil && tk != nil {
				select {
				case p.ch <- tk:
				default:
				}
			}
		}()
	}
}

// Acquire returns a freshly generated 3072-bit Paillier SealedTallyKey (using
// a pre-warmed key in <1ms when available, otherwise racing in-flight warmers
// against a bounded semaphore slot outside any swarm lock) and asynchronously
// refills the pool up to capacity.
func (p *PaillierKeyPool) Acquire() (*nex.SealedTallyKey, error) {
	p.refillMu.Lock()
	_, sem := p.ensureInitLocked()
	ch := p.ch
	p.refillMu.Unlock()

	select {
	case tk := <-ch:
		p.Warm()
		return tk, nil
	default:
	}
	select {
	case tk := <-ch:
		p.Warm()
		return tk, nil
	case sem <- struct{}{}:
		defer func() { <-sem }()
		select {
		case tk := <-ch:
			p.Warm()
			return tk, nil
		default:
		}
		tk, err := p.generateKeyWithTelemetry()
		if err != nil {
			return nil, err
		}
		p.Warm()
		return tk, nil
	}
}

// AcquireWithProvider obtains a fresh SealedTallyKey bound to providerID and bits,
// enforcing constant-time review posture when enforce is true.
func (p *PaillierKeyPool) AcquireWithProvider(providerID string, bits int, enforce bool) (*nex.SealedTallyKey, error) {
	if bits == 0 {
		bits = 3072
	}
	if !enforce && bits == 3072 && (providerID == "" || providerID == nex.HEProviderIDReferenceMathBig) {
		return p.Acquire()
	}
	start := time.Now()
	tk, err := nex.NewSealedTallyKeyWithProvider(providerID, bits, enforce)
	if err == nil && tk != nil {
		telemetry.Default().Nexum.ObservePaillierKeygen(time.Since(start))
	}
	return tk, err
}

// Release returns an unused key to the pool if OpenAccord aborts before creating
// the AccordSpec. Exposed, wiped, or excess keys are wiped synchronously.
func (p *PaillierKeyPool) Release(tk *nex.SealedTallyKey) {
	if tk == nil {
		return
	}
	if tk.IsExposed() || tk.IsWiped() {
		tk.Wipe()
		return
	}
	select {
	case p.ch <- tk:
	default:
		tk.Wipe()
	}
}
