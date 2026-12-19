package recheck

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/vestigium"
)

const (
	// DefaultConcurrency is the default bounded worker count used by CLI recheck passes.
	DefaultConcurrency = 4
	// DefaultBackoffBase is the initial exponential retry backoff for transient failures.
	DefaultBackoffBase = 5 * time.Second
	// DefaultBackoffMax caps exponential retry backoff for transient failures.
	DefaultBackoffMax = 5 * time.Minute
)

const (
	StatusPlanned    = "planned"
	StatusRefreshed  = "refreshed"
	StatusFailed     = "failed"
	StatusBlocked    = "blocked"
	StatusUnbound    = "unbound"
	StatusSuperseded = "superseded"
)

const (
	reasonUnbound           = "claim has no operator binding"
	reasonBlocked           = "blocked by unresolved upstream dependency"
	reasonExecutionFailed   = "pipeline execution failed"
	reasonExecutionCanceled = "pipeline execution canceled"
	reasonExecutionTimedOut = "pipeline execution timed out"
	reasonInvalidDigest     = "invalid evidence digest"
	reasonTargetSuperseded  = "target claim changed while running"
	reasonUpstreamChanged   = "upstream claim changed while running"
	reasonUpstreamExpired   = "upstream dependency expired while running"
	reasonUpstreamStale     = "upstream dependency became stale while running"
	reasonPersistFailed     = "graph update failed"
)

var (
	// ErrUnresolvedWork is returned from a real Run when one or more stale
	// claims could not be refreshed (failed, superseded, blocked, or unbound).
	ErrUnresolvedWork = errors.New("recheck: unresolved work")

	errPlanSuperseded = errors.New("recheck: superseded")
	errPlanInvalidTTL = errors.New("recheck: invalid binding ttl")
)

type claimPin struct {
	revision            uint64
	evidenceSHA256      string
	createdAt           time.Time
	statement           string
	author              string
	confidence          float64
	expiry              time.Time
	updatedAt           time.Time
	dependencies        []string
	dependencySnapshots map[string]vestigium.DependencySnapshot
}

type dispatchPin struct {
	claimID   string
	target    claimPin
	ancestors map[string]claimPin
}

// A Session belongs to one graph and one fixed set of operator bindings.
// Failed attempts stay visible without being resubmitted on every watch tick.
// Changing the failed claim or one of its inputs makes it eligible again; when
// BackoffBase > 0, transient failures also become eligible after exponential backoff.
type Session struct {
	// Concurrency bounds concurrent dispatch of independent ready claims.
	// Values <= 1 preserve sequential one-claim-per-reload execution.
	Concurrency int
	// BackoffBase sets the initial exponential backoff for failed claims.
	// Zero disables time-based retry (retry only when inputs change).
	BackoffBase time.Duration
	// BackoffMax caps exponential retry backoff (defaults to DefaultBackoffMax
	// when BackoffBase > 0 and BackoffMax <= 0).
	BackoffMax time.Duration

	failed map[string]failure
}

type failure struct {
	pin         dispatchPin
	item        Item
	attempts    int
	nextRetryAt time.Time
}

type dispatchJob struct {
	id      string
	pin     dispatchPin
	binding Binding
	ttl     time.Duration
}

func computeBackoff(attempts int, base, maxDelay time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	if maxDelay <= 0 {
		maxDelay = DefaultBackoffMax
	}
	if maxDelay < base {
		maxDelay = base
	}
	delay := base
	for i := 1; i < attempts; i++ {
		if delay >= maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	return min(delay, maxDelay)
}

func Run(ctx context.Context, path string, bindings map[string]Binding, execute Execute, now Clock) (Report, error) {
	return new(Session).Run(ctx, path, bindings, execute, now)
}

// Run visits stale claims upstream first. A nil executor produces an offline
// plan. After any wave dispatch, use the latest graph to decide what is still stale.
func (s *Session) Run(ctx context.Context, path string, bindings map[string]Binding, execute Execute, now Clock) (Report, error) {
	report := Report{Items: []Item{}}
	if ctx == nil {
		ctx = context.Background()
	}
	if now == nil {
		now = time.Now
	}
	var clockMu sync.Mutex
	safeNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now()
	}
	ttls, err := validateBindingTTLs(bindings)
	if err != nil {
		return report, err
	}
	workers := s.Concurrency
	if workers < 1 {
		workers = 1
	}
	handled := make(map[string]string)
	for {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		g, err := vestigium.Load(path)
		if err != nil {
			return report, err
		}
		at := safeNow().UTC()
		queue, err := g.RevalidationQueue(at)
		if err != nil {
			return report, err
		}
		if execute == nil {
			for _, qi := range queue {
				id := qi.ClaimID
				if _, done := handled[id]; done {
					continue
				}
				if err := ctx.Err(); err != nil {
					return report, err
				}
				blocked := unresolvedDryBlockers(qi.BlockingDependencies, handled)
				_, bound := bindings[id]
				item := Item{ClaimID: id}
				switch {
				case len(blocked) > 0:
					item.Status, item.Reason, item.BlockedBy = StatusBlocked, reasonBlocked, blocked
				case !bound:
					item.Status, item.Reason = StatusUnbound, reasonUnbound
				default:
					item.Status = StatusPlanned
				}
				handled[id] = item.Status
				report.Items = append(report.Items, item)
			}
			break
		}

		var wave []dispatchJob
		var deferredBlocked []Item
		for _, qi := range queue {
			id := qi.ClaimID
			if _, done := handled[id]; done {
				continue
			}
			if err := ctx.Err(); err != nil {
				return report, err
			}
			blocked := qi.BlockingDependencies
			if len(blocked) > 0 {
				deferredBlocked = append(deferredBlocked, Item{
					ClaimID:   id,
					Status:    StatusBlocked,
					Reason:    reasonBlocked,
					BlockedBy: blocked,
				})
				continue
			}
			binding, bound := bindings[id]
			if !bound {
				item := Item{ClaimID: id, Status: StatusUnbound, Reason: reasonUnbound}
				handled[id] = item.Status
				report.Items = append(report.Items, item)
				continue
			}
			pin, err := captureDispatchPin(g, id, at)
			if err != nil {
				return report, err
			}
			if last, ok := s.failed[id]; ok && reflect.DeepEqual(last.pin, pin) {
				retryDue := s.BackoffBase > 0 && !last.nextRetryAt.IsZero() && !at.Before(last.nextRetryAt)
				if !retryDue {
					handled[id] = last.item.Status
					report.Items = append(report.Items, last.item)
					continue
				}
			}
			wave = append(wave, dispatchJob{
				id:      id,
				pin:     pin,
				binding: cloneBinding(binding),
				ttl:     ttls[id],
			})
			if workers == 1 {
				break
			}
		}

		if len(wave) == 0 {
			for _, item := range deferredBlocked {
				handled[item.ClaimID] = item.Status
				report.Items = append(report.Items, item)
			}
			break
		}

		results := make([]Item, len(wave))
		if workers == 1 || len(wave) == 1 {
			for i, job := range wave {
				results[i] = refresh(ctx, path, job.pin, job.binding, job.ttl, execute, safeNow)
			}
		} else {
			sem := make(chan struct{}, min(workers, len(wave)))
			var wg sync.WaitGroup
			for i, job := range wave {
				if ctx.Err() != nil {
					results[i] = Item{
						ClaimID: job.id,
						Status:  StatusFailed,
						Reason:  executionErrorReason(ctx, ctx.Err()),
					}
					continue
				}
				sem <- struct{}{}
				wg.Add(1)
				go func(idx int, dj dispatchJob) {
					defer wg.Done()
					defer func() { <-sem }()
					results[idx] = refresh(ctx, path, dj.pin, dj.binding, dj.ttl, execute, safeNow)
				}(i, job)
			}
			wg.Wait()
		}

		for i, job := range wave {
			item := results[i]
			prev, hadPrev := s.failed[job.id]
			delete(s.failed, job.id)
			if item.Status == StatusFailed {
				if s.failed == nil {
					s.failed = make(map[string]failure)
				}
				attempts := 1
				if hadPrev && reflect.DeepEqual(prev.pin, job.pin) {
					attempts = prev.attempts + 1
				}
				rec := failure{pin: job.pin, item: item, attempts: attempts}
				if s.BackoffBase > 0 {
					delay := computeBackoff(attempts, s.BackoffBase, s.BackoffMax)
					nextRetry := safeNow().UTC().Add(delay)
					rec.nextRetryAt = nextRetry
					item.NextRetryAt = nextRetry.Format(time.RFC3339Nano)
					rec.item = item
				}
				s.failed[job.id] = rec
			}
			handled[job.id] = item.Status
			report.Items = append(report.Items, item)
		}
	}
	if execute == nil {
		return report, nil
	}
	return report, aggregateUnresolvedError(report)
}

// Run the pipeline without holding Vestigium's writer lock. Compare the full
// input snapshot and publish the new evidence in one short transaction.
func refresh(ctx context.Context, path string, pin dispatchPin, binding Binding, ttl time.Duration, execute Execute, now Clock) Item {
	receipt, err := execute(ctx, pin.claimID, binding)
	item := Item{ClaimID: pin.claimID, Status: StatusFailed, RunID: strings.TrimSpace(receipt.RunID)}
	if err != nil || ctx.Err() != nil {
		item.Reason = executionErrorReason(ctx, err)
		return item
	}
	digest, err := vestigium.NormalizeSHA256(receipt.Digest)
	if err != nil {
		item.Reason = reasonInvalidDigest
		return item
	}
	err = vestigium.Update(path, func(latest *vestigium.Graph) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		at, err := currentTime(now)
		if err != nil {
			return err
		}
		reason, ok, err := verifyDispatchPin(latest, pin, at)
		if err != nil {
			return err
		}
		if !ok {
			item.Reason = reason
			return errPlanSuperseded
		}
		expiry := at.Add(ttl)
		_, err = latest.Revise(vestigium.ClaimRevision{ID: pin.claimID, EvidenceSHA256: &digest, Expiry: &expiry}, at)
		return err
	})
	switch {
	case err == nil:
		item.Status, item.Digest = StatusRefreshed, digest
		item.TaskID, item.ResultHash = receipt.TaskID, receipt.ResultHash
	case errors.Is(err, errPlanSuperseded):
		item.Status = StatusSuperseded
	default:
		item.Reason = reasonPersistFailed
	}
	return item
}

func validateBindingTTLs(bindings map[string]Binding) (map[string]time.Duration, error) {
	if len(bindings) == 0 {
		return nil, nil
	}
	ids := slices.Sorted(maps.Keys(bindings))

	ttls := make(map[string]time.Duration, len(bindings))
	for _, id := range ids {
		d, err := parsePositiveTTL(bindings[id].TTL)
		if err != nil {
			return nil, fmt.Errorf("%w: claim %s", errPlanInvalidTTL, id)
		}
		ttls[id] = d
	}
	return ttls, nil
}

func parsePositiveTTL(raw string) (time.Duration, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, errPlanInvalidTTL
	}
	d, err := time.ParseDuration(trimmed)
	if err != nil || d <= 0 {
		return 0, errPlanInvalidTTL
	}
	return d, nil
}

func currentTime(now Clock) (time.Time, error) {
	ts := now()
	if ts.IsZero() {
		return time.Time{}, vestigium.ErrInvalidTime
	}
	return ts.UTC(), nil
}

func unresolvedDryBlockers(blockingDeps []string, statuses map[string]string) []string {
	if len(blockingDeps) == 0 {
		return nil
	}
	var out []string
	for _, dep := range blockingDeps {
		if statuses[dep] != StatusPlanned {
			out = append(out, dep)
		}
	}
	return out
}

func cloneBinding(b Binding) Binding {
	out := b
	if b.Inputs != nil {
		out.Inputs = maps.Clone(b.Inputs)
	}
	if b.WorkspaceURIs != nil {
		out.WorkspaceURIs = slices.Clone(b.WorkspaceURIs)
	}
	return out
}

func pinClaim(c vestigium.Claim) claimPin {
	return claimPin{
		revision:            c.Revision,
		createdAt:           c.CreatedAt.UTC(),
		evidenceSHA256:      c.EvidenceSHA256,
		statement:           c.Statement,
		author:              c.Author,
		confidence:          c.Confidence,
		expiry:              c.Expiry.UTC(),
		updatedAt:           c.UpdatedAt.UTC(),
		dependencies:        slices.Clone(c.Dependencies),
		dependencySnapshots: maps.Clone(c.DependencySnapshots),
	}
}

func matchesPin(c vestigium.Claim, p claimPin) bool {
	return c.Revision == p.revision && c.CreatedAt.Equal(p.createdAt) &&
		c.EvidenceSHA256 == p.evidenceSHA256 &&
		c.Statement == p.statement &&
		c.Author == p.author &&
		c.Confidence == p.confidence &&
		c.Expiry.UTC().Equal(p.expiry) &&
		c.UpdatedAt.UTC().Equal(p.updatedAt) &&
		slices.Equal(c.Dependencies, p.dependencies) &&
		maps.Equal(c.DependencySnapshots, p.dependencySnapshots)
}

func captureDispatchPin(g *vestigium.Graph, claimID string, now time.Time) (dispatchPin, error) {
	target, ok := g.Get(claimID)
	if !ok {
		return dispatchPin{}, fmt.Errorf("%w: %s", vestigium.ErrClaimNotFound, claimID)
	}
	prov, err := g.Provenance(claimID, now)
	if err != nil {
		return dispatchPin{}, err
	}
	ancestors := make(map[string]claimPin, len(prov.Ancestors))
	for _, anc := range prov.Ancestors {
		ac, exists := g.Get(anc.ID)
		if !exists {
			return dispatchPin{}, fmt.Errorf("%w: %s", vestigium.ErrClaimNotFound, anc.ID)
		}
		ancestors[anc.ID] = pinClaim(ac)
	}
	return dispatchPin{
		claimID:   claimID,
		target:    pinClaim(target),
		ancestors: ancestors,
	}, nil
}

func verifyDispatchPin(g *vestigium.Graph, pin dispatchPin, writeNow time.Time) (string, bool, error) {
	currTarget, ok := g.Get(pin.claimID)
	if !ok || !matchesPin(currTarget, pin.target) {
		return reasonTargetSuperseded, false, nil
	}

	prov, err := g.Provenance(pin.claimID, writeNow)
	if err != nil {
		if errors.Is(err, vestigium.ErrClaimNotFound) {
			return reasonTargetSuperseded, false, nil
		}
		return "", false, err
	}

	if len(prov.Ancestors) != len(pin.ancestors) {
		return reasonUpstreamChanged, false, nil
	}

	for _, anc := range prov.Ancestors {
		pinnedAnc, exists := pin.ancestors[anc.ID]
		if !exists {
			return reasonUpstreamChanged, false, nil
		}
		currAnc, exists := g.Get(anc.ID)
		if !exists || !matchesPin(currAnc, pinnedAnc) {
			return reasonUpstreamChanged, false, nil
		}
	}

	for _, anc := range prov.Ancestors {
		if anc.Expired || !writeNow.Before(anc.Expiry.UTC()) {
			return reasonUpstreamExpired, false, nil
		}
	}

	for _, anc := range prov.Ancestors {
		if anc.Stale {
			return reasonUpstreamStale, false, nil
		}
	}

	if !prov.Stale {
		return reasonTargetSuperseded, false, nil
	}

	return "", true, nil
}

func executionErrorReason(ctx context.Context, err error) string {
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled):
		return reasonExecutionCanceled
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return reasonExecutionTimedOut
	default:
		return reasonExecutionFailed
	}
}

func aggregateUnresolvedError(report Report) error {
	var failed, superseded, blocked, unbound int
	for _, item := range report.Items {
		switch item.Status {
		case StatusRefreshed:
		case StatusFailed:
			failed++
		case StatusSuperseded:
			superseded++
		case StatusBlocked:
			blocked++
		case StatusUnbound:
			unbound++
		}
	}
	total := failed + superseded + blocked + unbound
	if total == 0 {
		return nil
	}
	return fmt.Errorf(
		"%w: %d claim(s) unresolved (failed=%d, superseded=%d, blocked=%d, unbound=%d)",
		ErrUnresolvedWork, total, failed, superseded, blocked, unbound,
	)
}
