package experience

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// One local publisher, shared by all roots in this population. Assignment
// and the endpoint are independent of the prediction ledger.
const (
	TrialID               = "memoria-start-v1"
	DurationUpTrialPrefix = "memoria-duration-up-"
	DurationUpTrialID     = "memoria-duration-up-v1"
)

const (
	ForecastArm = "forecast"
	AssistArm   = "assist"
)

type Outcome struct {
	RepairLane                                                               string `json:",omitempty"`
	Finished                                                                 time.Time
	Completed                                                                bool
	Tasks, Accepted, FirstPass, InfraRetries, CodeReworks, Reworked, Reworks int
	Evaluated, Raised, Lowered, Switched, EffortRequested, MissingBoard      int
	WouldRaise                                                               int     `json:"would_raise,omitempty"`
	Unknown                                                                  int     `json:"unknown,omitempty"`
	CostKnown                                                                bool    `json:"cost_known"`
	CostUnit                                                                 string  `json:"cost_unit,omitempty"`
	CostValue                                                                float64 `json:"cost_value,omitempty"`
}

type enrollment struct {
	Key     string
	Arm     string
	Started time.Time
	Samples int
	Members map[string]Outcome
}

func validTrialID(trialID string) error {
	if trialID == "" || trialID == "." || trialID == ".." || filepath.Base(trialID) != trialID {
		return errors.New("memoria: invalid trial identifier")
	}
	for _, r := range trialID {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.'
		if !ok {
			return errors.New("memoria: invalid trial identifier")
		}
	}
	return nil
}

func (s *Store) trialRows() ([]enrollment, error) {
	return s.trialRowsForTrial(TrialID)
}

func (s *Store) trialRowsForTrial(trialID string) ([]enrollment, error) {
	if err := validTrialID(trialID); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(s.dir, trialID+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var rows []enrollment
	if err = json.Unmarshal(raw, &rows); err != nil || rows == nil {
		return nil, errors.New("memoria: invalid trial ledger")
	}
	seen := map[string]bool{}
	for i, r := range rows {
		if len(r.Key) != 64 || seen[r.Key] || r.Started.IsZero() || r.Members == nil || (r.Arm != ForecastArm && r.Arm != AssistArm) || (i%2 == 1 && rows[i-1].Arm == r.Arm) {
			return nil, errors.New("memoria: inconsistent enrollment")
		}
		seen[r.Key] = true
	}
	return rows, nil
}

func (s *Store) saveRowsForTrial(trialID string, rows []enrollment) error {
	if err := validTrialID(trialID); err != nil {
		return err
	}
	var payload any = rows
	if trialID == TrialID {
		// Preserve legacy memoria-start-v1.json serialization without injecting
		// "cost_known":false onto existing legacy outcome records.
		type legacyOutcome struct {
			RepairLane                                                               string `json:",omitempty"`
			Finished                                                                 time.Time
			Completed                                                                bool
			Tasks, Accepted, FirstPass, InfraRetries, CodeReworks, Reworked, Reworks int
			Evaluated, Raised, Lowered, Switched, EffortRequested, MissingBoard      int
			WouldRaise                                                               int     `json:"would_raise,omitempty"`
			Unknown                                                                  int     `json:"unknown,omitempty"`
			CostKnown                                                                bool    `json:"cost_known,omitempty"`
			CostUnit                                                                 string  `json:"cost_unit,omitempty"`
			CostValue                                                                float64 `json:"cost_value,omitempty"`
		}
		type legacyEnrollment struct {
			Key     string
			Arm     string
			Started time.Time
			Samples int
			Members map[string]legacyOutcome
		}
		legacy := make([]legacyEnrollment, len(rows))
		for i, r := range rows {
			members := make(map[string]legacyOutcome, len(r.Members))
			for k, v := range r.Members {
				members[k] = legacyOutcome(v)
			}
			legacy[i] = legacyEnrollment{
				Key:     r.Key,
				Arm:     r.Arm,
				Started: r.Started,
				Samples: r.Samples,
				Members: members,
			}
		}
		payload = legacy
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(s.dir, 0700); err != nil {
		return err
	}
	return writeFile(filepath.Join(s.dir, trialID+".json"), raw)
}

// Assign only at new root admission for the legacy TrialID ledger. An empty start
// time is a lookup for children and restored swarms.
func (s *Store) Assign(root string, start time.Time, samples int, firstAssist bool) (string, error) {
	return s.AssignForTrial(TrialID, root, start, samples, firstAssist)
}

// AssignForTrial pairs consecutive new roots into forecast/assist arms inside a
// dedicated ledger identified by trialID.
func (s *Store) AssignForTrial(trialID, root string, start time.Time, samples int, firstAssist bool) (string, error) {
	if root == "" || s.dir == "" || samples < 0 {
		return "", errors.New("memoria: invalid enrollment")
	}
	if err := validTrialID(trialID); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.assignLocked(trialID, root, start, samples, firstAssist)
}

func (s *Store) assignLocked(trialID, root string, start time.Time, samples int, firstAssist bool) (string, error) {
	rows, err := s.trialRowsForTrial(trialID)
	if err != nil {
		return "", err
	}
	id := digest([]byte(root))
	for _, r := range rows {
		if r.Key == id {
			return r.Arm, nil
		}
	}
	if start.IsZero() {
		return "", nil
	}
	// Consecutive roots form a randomized pair. The second receives the
	// complementary assignment, even after a daemon restart.
	if n := len(rows); n%2 == 1 {
		firstAssist = rows[n-1].Arm == ForecastArm
	}
	a := ForecastArm
	if firstAssist {
		a = AssistArm
	}
	rows = append(rows, enrollment{Key: id, Arm: a, Started: start.UTC(), Samples: samples, Members: make(map[string]Outcome)})
	if err = s.saveRowsForTrial(trialID, rows); err != nil {
		return "", err
	}
	return a, nil
}

// Record stores terminal member outcomes in the legacy TrialID ledger.
func (s *Store) Record(root, member string, out Outcome) error {
	return s.RecordForTrial(TrialID, root, member, out)
}

// RecordForTrial records an idempotent terminal outcome keyed by (root, member)
// inside the isolated trialID ledger.
func (s *Store) RecordForTrial(trialID, root, member string, out Outcome) error {
	if root == "" || member == "" || out.Finished.IsZero() || s.dir == "" {
		return errors.New("memoria: invalid outcome")
	}
	if err := validTrialID(trialID); err != nil {
		return err
	}
	if out.CostKnown {
		unit := strings.TrimSpace(out.CostUnit)
		if unit == "" || math.IsNaN(out.CostValue) || math.IsInf(out.CostValue, 0) || out.CostValue < 0 {
			out.CostKnown = false
			out.CostUnit = ""
			out.CostValue = 0
		} else {
			out.CostUnit = unit
		}
	} else {
		out.CostUnit = ""
		out.CostValue = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.trialRowsForTrial(trialID)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if r.Key != digest([]byte(root)) {
			continue
		}
		if member == root && out.Finished.Before(r.Started) {
			return errors.New("memoria: completion precedes start")
		}
		key := digest([]byte(member))
		if _, ok := r.Members[key]; ok {
			return nil
		}
		r.Members[key] = out
		return s.saveRowsForTrial(trialID, rows)
	}
	return errors.New("memoria: outcome missing enrollment")
}

// ArmTotals includes all enrollment, including failures and work still in
// flight. Task counts cover terminal members of ended trees.
type ArmTotals struct {
	Assigned, Completed, OtherTerminal, Open, OnTime                         int
	Tasks, Accepted, FirstPass, InfraRetries, CodeReworks, Reworked, Reworks int
	Evaluated, Raised, Lowered, Switched, EffortRequested, MissingBoard      int
	WouldRaise, Unknown                                                      int
	CostKnownRoots, CostUnknownRoots                                         int
	CostUnit                                                                 string
	CostValueTotal                                                           float64
	CostMixedUnits                                                           bool
	MeanPriorSamples                                                         float64
	CompletedMeanSeconds                                                     *float64
}
type Difference struct {
	Pairs                                         int
	ForecastMean, AssistMean, AssistMinusForecast float64
	ReductionPct, PairedSE                        *float64
}
type Period struct {
	FirstPair                     int
	Forecast, Assist              ArmTotals
	CappedSeconds, ReworksPerRoot *Difference
}
type TrialReport struct {
	Trial          string
	HorizonSeconds int
	Protocol       *ProtocolState `json:"protocol,omitempty"`
	Overall        Period
	Blocks         []Period
}

const trialHorizon = time.Hour

func (a *ArmTotals) count(r enrollment, horizon time.Duration) {
	if horizon <= 0 {
		horizon = trialHorizon
	}
	a.Assigned++
	a.MeanPriorSamples += (float64(r.Samples) - a.MeanPriorSamples) / float64(a.Assigned)
	root, done := r.Members[r.Key]
	if !done {
		a.Open++
		return
	}
	if root.Completed {
		a.Completed++
		if a.CompletedMeanSeconds == nil {
			a.CompletedMeanSeconds = new(float64)
		}
		elapsed := root.Finished.Sub(r.Started)
		*a.CompletedMeanSeconds += (elapsed.Seconds() - *a.CompletedMeanSeconds) / float64(a.Completed)
		if elapsed <= horizon {
			a.OnTime++
		}
	} else {
		a.OtherTerminal++
	}
	if root.CostKnown && root.CostUnit != "" {
		a.CostKnownRoots++
		if !a.CostMixedUnits {
			if a.CostUnit == "" {
				a.CostUnit = root.CostUnit
			}
			if a.CostUnit == root.CostUnit {
				a.CostValueTotal += root.CostValue
			} else {
				a.CostMixedUnits = true
				a.CostUnit = ""
				a.CostValueTotal = 0
			}
		}
	} else {
		a.CostUnknownRoots++
	}
	for _, x := range r.Members {
		a.Tasks += x.Tasks
		a.Accepted += x.Accepted
		a.Reworked += x.Reworked
		a.Reworks += x.Reworks
		a.FirstPass += x.FirstPass
		a.InfraRetries += x.InfraRetries
		a.CodeReworks += x.CodeReworks
		a.Evaluated += x.Evaluated
		a.Raised += x.Raised
		a.Lowered += x.Lowered
		a.Switched += x.Switched
		a.EffortRequested += x.EffortRequested
		a.MissingBoard += x.MissingBoard
		a.WouldRaise += x.WouldRaise
		a.Unknown += x.Unknown
	}
}

func paired(pairs [][2]float64) *Difference {
	n := float64(len(pairs))
	if n == 0 {
		return nil
	}
	d := &Difference{Pairs: len(pairs)}
	for _, p := range pairs {
		d.ForecastMean += p[0] / n
		d.AssistMean += p[1] / n
	}
	d.AssistMinusForecast = d.AssistMean - d.ForecastMean
	if d.ForecastMean > 0 {
		v := -100 * d.AssistMinusForecast / d.ForecastMean
		d.ReductionPct = &v
	}
	if n > 1 {
		var ss float64
		for _, p := range pairs {
			z := p[1] - p[0] - d.AssistMinusForecast
			ss += z * z
		}
		se := math.Sqrt(ss / (n * (n - 1)))
		d.PairedSE = &se
	}
	return d
}

func period(rows []enrollment, start int, asof time.Time, horizon time.Duration) Period {
	if horizon <= 0 {
		horizon = trialHorizon
	}
	p := Period{FirstPair: 1 + start/2}
	var times, reworks [][2]float64
	for i, r := range rows {
		if r.Arm == ForecastArm {
			p.Forecast.count(r, horizon)
		} else {
			p.Assist.count(r, horizon)
		}
		if i%2 == 0 {
			continue
		}
		// Wait the same full horizon for both assignments. A cancellation or
		// failure cannot appear faster than a successful early completion.
		f, a := rows[i-1], r
		if f.Arm == AssistArm {
			a, f = f, a
		}
		if asof.Sub(f.Started) < horizon || asof.Sub(a.Started) < horizon {
			continue
		}
		var t, w [2]float64
		ended := true
		for j, x := range []enrollment{f, a} {
			o, ok := x.Members[x.Key]
			t[j] = horizon.Seconds()
			if !ok {
				ended = false
				continue
			}
			if o.Completed {
				t[j] = min(t[j], o.Finished.Sub(x.Started).Seconds())
			}
			for _, member := range x.Members {
				w[j] += float64(member.Reworks)
			}
		}
		times = append(times, t)
		if ended {
			reworks = append(reworks, w)
		}
	}
	p.CappedSeconds = paired(times)
	p.ReworksPerRoot = paired(reworks)
	return p
}

// Report is a read-only look at current legacy TrialID outcomes. A new block
// begins every ten pairs, so earlier periods never shift as new swarms start.
func (s *Store) Report(now time.Time) (TrialReport, error) {
	return s.ReportForTrial(TrialID, now)
}

// ReportForTrial inspects current outcomes in the isolated trialID ledger.
func (s *Store) ReportForTrial(trialID string, now time.Time) (TrialReport, error) {
	if err := validTrialID(trialID); err != nil {
		return TrialReport{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.trialRowsForTrial(trialID)
	if err != nil {
		return TrialReport{}, err
	}
	protoState, pErr := s.readProtocolStateLocked(trialID)
	if pErr != nil && !errors.Is(pErr, os.ErrNotExist) {
		return TrialReport{}, pErr
	}
	horizon := trialHorizon
	if protoState != nil && protoState.Protocol.HorizonSeconds > 0 {
		horizon = time.Duration(protoState.Protocol.HorizonSeconds) * time.Second
	}
	report := TrialReport{
		Trial:          trialID,
		HorizonSeconds: int(horizon.Seconds()),
		Protocol:       protoState,
		Overall:        period(rows, 0, now, horizon),
	}
	for i := 0; i < len(rows); i += 20 {
		report.Blocks = append(report.Blocks, period(rows[i:min(i+20, len(rows))], i, now, horizon))
	}
	return report, nil
}
