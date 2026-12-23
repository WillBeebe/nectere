// Package metricmemory checkpoints process-local observations without putting
// telemetry storage on the critical path of a tool call or swarm transition.
package metricmemory

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/mater/activity"
	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const cadence = 30 * time.Second

// Roots projects persisted local state. Only the recovery goroutine sees IDs.
type Roots struct {
	Read func(context.Context, string, string, []byte) (m.Root, bool, error)
	Walk func(context.Context, string, []byte, func(m.Root) error) error
}

type Service struct {
	cancel                        context.CancelFunc
	done                          chan struct{}
	hints                         chan string
	loopOnce                      sync.Once
	rootLoop                      *activity.Loop
	mu                            sync.RWMutex // pins the open store for the duration of a reader
	store                         *Store
	failures, conflicts, deferred atomic.Uint64
	lastCommit                    atomic.Int64
	stopped                       atomic.Bool
	checkpointsStopped            atomic.Bool
}

func enabled() bool {
	return os.Getenv("NECTERE_MEMORIA_METRICS") == "local" && !telemetry.IsDisabled()
}

// Start takes the enablement baseline before any asynchronous storage work.
// A disabled collector creates neither a directory nor a goroutine.
func Start(dir string, roots Roots) *Service {
	if !enabled() || dir == "" {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{cancel: cancel, done: make(chan struct{}), hints: make(chan string, 64)}
	var id [16]byte
	rand.Read(id[:])
	cur := &cursor{boot: hex.EncodeToString(id[:]), read: snapshot}
	cur.prepare(time.Now(), false)
	go s.run(ctx, dir, roots, cur)
	return s
}

func (s *Service) recoveryLoop() *activity.Loop {
	s.loopOnce.Do(func() { s.rootLoop = activity.New() })
	return s.rootLoop
}

// Notify is deliberately lossy. The persisted eligibility marker, not this
// channel, is the durable source for the periodic and startup scans.
func (s *Service) Notify(id string) {
	select {
	case s.hints <- id:
		s.recoveryLoop().Signal()
	default:
		s.deferred.Add(1)
	}
}

func (s *Service) Close() {
	if s == nil {
		return
	}
	s.cancel()
	select {
	case <-s.done:
	case <-time.After(2 * time.Second):
		log.Print("metrics history: shutdown deadline exceeded")
	}
}

func fatalStorage(err error) bool {
	return errors.Is(err, ErrCorrupt) || errors.Is(err, errPrivate)
}

func (s *Service) record(err error) {
	if errors.Is(err, ErrConflict) {
		s.conflicts.Add(1)
	} else {
		s.failures.Add(1)
	}
}

func (s *Service) run(ctx context.Context, dir string, roots Roots, c *cursor) {
	defer close(s.done)
	defer s.stopped.Store(true)
	var db *Store
	for backoff := time.Second; ; backoff = min(backoff*2, time.Minute) {
		if !enabled() {
			return
		}
		op, cancel := context.WithTimeout(ctx, 3*time.Second)
		opened, err := openAt(op, dir, c.taken.UnixMilli())
		cancel()
		if err == nil {
			db = opened
			break
		}
		s.record(err)
		if backoff == time.Second {
			log.Print("metrics history: cannot open local storage")
		}
		if fatalStorage(err) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
	s.mu.Lock()
	s.store = db
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.stopped.Store(true)
		s.store = nil
		s.mu.Unlock()
		if err := db.Close(); err != nil {
			log.Print("metrics history: local store close failed")
		}
	}()
	// Read source databases separately: a busy or very large history must not
	// delay the process checkpoint. Only this loop submits writes to the ledger.
	rows := make(chan m.Root, 32)
	if roots.Walk != nil && roots.Read != nil {
		scanCtx, stopScan := context.WithCancel(ctx)
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			s.recoverRoots(scanCtx, dir, db.Key(), roots, rows)
		}()
		defer func() { stopScan(); <-finished }()
	}
	tick := time.NewTicker(cadence)
	defer tick.Stop()
	flush := func(ctx context.Context, now time.Time, final bool) bool {
		if !enabled() {
			return false
		}
		if s.checkpointsStopped.Load() {
			return true
		}
		// Bound each commit independently, including an outstanding retry before
		// the final checkpoint. Close also imposes a deadline on the whole drain.
		put := func(ctx context.Context, sample m.Sample) error {
			op, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
			defer cancel()
			return db.Put(op, sample)
		}
		err := c.flush(ctx, put, now, final)
		if err == nil {
			s.lastCommit.Store(c.last.UnixMilli())
			return true
		}
		s.record(err)
		if errors.Is(err, ErrConflict) || errors.Is(err, errInvalid) {
			// A bad sequence is local to this boot. Continue serving committed
			// samples and writing independently keyed root outcomes.
			s.checkpointsStopped.Store(true)
			log.Print("metrics history: checkpoint stream stopped; root capture remains active")
			return true
		}
		if final || fatalStorage(err) {
			log.Print("metrics history: checkpoint stream stopped")
			return false
		}
		return true
	}
	if !flush(ctx, c.taken, false) {
		return
	}
	for {
		select {
		case <-ctx.Done():
			flush(context.Background(), time.Now(), true)
			return
		case <-tick.C:
			if !flush(ctx, time.Now(), false) {
				return
			}
		case root := <-rows:
			if !enabled() {
				return
			}
			if root.EndMS < db.EpochMS() || root.EndMS < time.Now().Add(-30*24*time.Hour).UnixMilli() {
				continue
			}
			op, cancel := context.WithTimeout(ctx, time.Second)
			err := db.PutRoot(op, root)
			cancel()
			if err != nil && ctx.Err() == nil {
				s.record(err)
				if fatalStorage(err) {
					return
				}
			}
		}
	}
}

func (s *Service) recoverRoots(ctx context.Context, dir string, key []byte, roots Roots, rows chan<- m.Root) {
	emit := func(r m.Root) error {
		select {
		case rows <- r:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	startup := true
	scanCtx, stop := context.WithCancel(ctx)
	defer stop()
	_ = s.recoveryLoop().Run(scanCtx, 5*time.Minute, func(ctx context.Context, cause activity.Cause) {
		if !enabled() {
			stop()
			return
		}
		if startup || cause == activity.Reconcile {
			startup = false
			if err := roots.Walk(ctx, dir, key, emit); err != nil && ctx.Err() == nil {
				s.deferred.Add(1)
			}
		}
		// Snapshot the queue depth. New arrivals signal another pass, so a
		// steady stream of hints cannot starve the periodic sweep.
		for range len(s.hints) {
			if ctx.Err() != nil || !enabled() {
				stop()
				return
			}
			id := <-s.hints
			op, cancel := context.WithTimeout(ctx, 2*time.Second)
			r, ok, err := roots.Read(op, dir, id, key)
			cancel()
			if err != nil {
				s.deferred.Add(1)
				continue
			}
			if ok && emit(r) != nil {
				return
			}
		}
	})
}

// Query never samples the live counters. Keep errors and local identifiers out
// of both the operator response and health logs.
func (s *Service) Query(ctx context.Context, since time.Duration) (any, error) {
	if !enabled() || since <= 0 || since > 30*24*time.Hour {
		return nil, errors.New("metrics history unavailable")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	db := s.store
	now := time.Now()
	last := s.lastCommit.Load()
	h := health{CheckpointsStopped: s.checkpointsStopped.Load(), LastCommitMS: last, Bytes: -1, Failures: s.failures.Load(), Conflicts: s.conflicts.Load(), Deferred: s.deferred.Load(), Stopped: s.stopped.Load()}
	if last > 0 {
		h.AgeMS = max(0, now.UnixMilli()-last)
	}
	result := history{Source: "daemon_all", RootSource: "live_completed_roots", Health: h, P95: make(map[string]string)}
	if db == nil {
		// A terminal storage fault still has useful health counters. Never claim
		// that the absence of a readable ledger is a successful empty query.
		if h.Stopped || h.Failures > 0 {
			return result, nil
		}
		return nil, errors.New("metrics history unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	r, err := db.Query(ctx, now.Add(-since))
	if err != nil {
		if fatalStorage(err) {
			result.Health.Stopped = true
			return result, nil
		}
		return nil, errors.New("metrics history read failed")
	}
	result.Report = r
	if first, err := db.earliestMS(ctx); err == nil {
		result.Health.EarliestMS = first
	}
	result.Health.Readable = true
	if size, err := db.Size(); err == nil {
		result.Health.Bytes = size
	}
	if calls := r.Values.Counters["mcp_calls"]; calls > 0 {
		rate := float64(r.Values.Counters["mcp_errors"]) / float64(calls)
		result.MCPErrorRate = &rate
	}
	for name, buckets := range r.Values.Histograms {
		if band := percentile95(name, buckets); band != "" {
			result.P95[name] = band
		}
	}
	return result, nil
}

type history struct {
	m.Report
	MCPErrorRate *float64          `json:"mcp_error_rate"`
	P95          map[string]string `json:"p95_buckets"`
	Source       string            `json:"source"`
	RootSource   string            `json:"root_source"`
	Health       health            `json:"health"`
}

type health struct {
	EarliestMS         int64  `json:"earliest_ms,omitempty"`
	CheckpointsStopped bool   `json:"checkpoints_stopped"`
	Readable           bool   `json:"readable"`
	Stopped            bool   `json:"stopped"`
	LastCommitMS       int64  `json:"last_commit_ms,omitempty"`
	AgeMS              int64  `json:"age_ms"`
	Bytes              int64  `json:"bytes"`
	Failures           uint64 `json:"write_failures"`
	Conflicts          uint64 `json:"conflicts"`
	Deferred           uint64 `json:"deferred"`
}

// Report the bucket containing the nearest-rank p95, not a fabricated point
// estimate. Ignore empty histograms and reject an overflowing denominator.
func percentile95(name string, buckets [9]uint64) string {
	var labels [m.BucketCount]string
	switch unit, _ := m.HistogramUnit(name); unit {
	case m.UnitBytes:
		labels = [m.BucketCount]string{"[0,256B]", "(256B,1KiB]", "(1KiB,4KiB]", "(4KiB,16KiB]", "(16KiB,64KiB]", "(64KiB,256KiB]", "(256KiB,1MiB]", "(1MiB,16MiB]", ">16MiB"}
	case m.UnitDuration:
		labels = [m.BucketCount]string{"[0,1ms]", "(1ms,5ms]", "(5ms,25ms]", "(25ms,100ms]", "(100ms,500ms]", "(500ms,2s]", "(2s,10s]", "(10s,60s]", ">60s"}
	default:
		return ""
	}
	label, _ := m.BucketQuantile(buckets, labels, 95, 100)
	return label
}
