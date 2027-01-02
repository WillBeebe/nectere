package runtime

import (
	"crypto/sha256"
	"encoding/json"
	"sync"
	"time"

	dag "github.com/WillBeebe/cogitamus/base/deliberation"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// ReceiptAdviceStats measures post-commit questions separately from authoritative
// passes. Counters are process-local and deliberately have no identity labels.
type ReceiptAdviceStats struct {
	Actions        uint64 `json:"actions"`
	Lookups        uint64 `json:"lookups"`
	SecondLookups  uint64 `json:"second_lookups"`
	Reconcile      uint64 `json:"reconcile"`
	Recheck        uint64 `json:"recheck"`
	ChangedScope   uint64 `json:"changed_scope"`
	FlaggedApplied uint64 `json:"flagged_applied"`
	FlaggedUnknown uint64 `json:"flagged_unknown"`
	FlaggedPin     uint64 `json:"flagged_pin"`
	FlaggedOther   uint64 `json:"flagged_other"`
	ColdResets     uint64 `json:"cold_resets"`
	ElapsedNS      uint64 `json:"elapsed_ns"`
}

type receiptEvent struct {
	at      time.Time
	finding dag.Finding
}
type digest = [32]byte
type receiptAdvice struct {
	mu       sync.Mutex
	stats    ReceiptAdviceStats
	receipts map[digest]receiptEvent
	flagged  map[digest]bool
}

func receiptDigest(parts ...any) digest {
	// Only closed contract fields (strings, bounded parameters and integers).
	encoded, _ := json.Marshal(parts)
	return sha256.Sum256(encoded)
}

func receiptKeys(s contract.DecisionSnapshot, a contract.Action) (digest, digest) {
	intent := receiptDigest(s.SwarmID, a.Kind, a.Subject, a.Params, a.AuthorityMode)
	return receiptDigest(intent, s.PlanHead, s.WorkforceRev), intent
}

func (r *receiptAdvice) snapshot() ReceiptAdviceStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// observe is called once per newly committed batch. Suggestions are counted
// without editing the decision, its dependencies or the outbox.
func (r *receiptAdvice) observe(d CommittedDecision) {
	if len(d.Batch.Actions) == 0 {
		return
	}
	start := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range d.Batch.Actions {
		exact, intent := receiptKeys(d.Snapshot, a)
		trace := dag.Inspect(dag.Adaptive, dag.Sample{}, func(q dag.Question) dag.Finding {
			k := exact
			if q == dag.Related {
				k = intent
			}
			ev, ok := r.receipts[k]
			age := d.Snapshot.ObservedAt.Sub(ev.at)
			if !ok || age <= 0 || age > 30*time.Second {
				return dag.Missing
			}
			return ev.finding
		})
		r.stats.Actions++
		r.stats.Lookups += uint64(trace.Lookups)
		if trace.Lookups == 2 {
			r.stats.SecondLookups++
		}
		switch trace.Advice {
		case dag.Reconcile:
			r.stats.Reconcile++
		case dag.RecheckEligibility:
			r.stats.Recheck++
		case dag.CheckChangedScope:
			r.stats.ChangedScope++
		default:
			continue
		}
		if r.flagged == nil {
			r.flagged = make(map[digest]bool)
		}
		if len(r.flagged) >= 2048 {
			clear(r.flagged)
			r.stats.ColdResets++
		}
		r.flagged[receiptDigest(d.DecisionID, a.ActionID)] = true
	}
	r.stats.ElapsedNS += uint64(time.Since(start))
}

// Record only after the fenced or ordinary receipt write has succeeded.
func (r *receiptAdvice) record(d CommittedDecision, a contract.Action, res contract.ActionResult, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f := dag.Clear
	if res.Status == contract.ApplyRejected {
		switch res.Reason {
		case contract.ReasonUnknownResult:
			f = dag.Unresolved
		case contract.ReasonPinProtected:
			f = dag.Protected
		}
	}
	id := receiptDigest(d.DecisionID, a.ActionID)
	if r.flagged[id] {
		delete(r.flagged, id)
		switch {
		case res.Status == contract.ApplyApplied:
			r.stats.FlaggedApplied++
		case f == dag.Unresolved:
			r.stats.FlaggedUnknown++
		case f == dag.Protected:
			r.stats.FlaggedPin++
		default:
			r.stats.FlaggedOther++
		}
	}
	if !at.After(d.Snapshot.ObservedAt) {
		return
	}
	if r.receipts == nil {
		r.receipts = make(map[digest]receiptEvent)
	}
	if len(r.receipts) >= 4096 {
		clear(r.receipts)
		r.stats.ColdResets++
	}
	exact, intent := receiptKeys(d.Snapshot, a)
	for _, k := range []digest{exact, intent} {
		if at.After(r.receipts[k].at) {
			r.receipts[k] = receiptEvent{at, f}
		}
	}
}
