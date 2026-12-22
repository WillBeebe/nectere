// Command context-elastic-replay runs offline Context Elasticity replay,
// 8-arm factorial + ablation qualification, simulation-based power estimation,
// and redacted decision report generation. It makes zero live provider calls
// and writes exclusively into the caller-specified -out directory.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
)

const cliUsage = `usage: context-elastic-replay <subcommand> [flags]

Subcommands (offline only, zero live provider calls; all require -out DIR):
  replay     Replay JSONL or built-in synthetic trace through ReplayEngine
  factorial  Run offline 8-arm factorial (A..H) + ProductionRef + ablations
  power      Simulate sample size (>=90% power) and budget forecast
  report     Generate redacted decision report from factorial_report.json
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = io.WriteString(stderr, cliUsage)
		return 2
	}
	sub := strings.TrimSpace(args[0])
	switch sub {
	case "replay":
		return runReplay(args[1:], stdout, stderr)
	case "factorial":
		return runFactorial(args[1:], stdout, stderr)
	case "power":
		return runPower(args[1:], stdout, stderr)
	case "report":
		return runReport(args[1:], stdout, stderr)
	case "-h", "--help", "help":
		_, _ = io.WriteString(stdout, cliUsage)
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "unknown subcommand %q\n%s", sub, cliUsage)
		return 2
	}
}

func ensureOutDir(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("-out directory is required (writes only to -out)")
	}
	clean := filepath.Clean(trimmed)
	if err := os.MkdirAll(clean, 0o755); err != nil {
		return "", fmt.Errorf("create -out dir: %w", err)
	}
	return clean, nil
}

func writeOutFile(outDir, filename string, data []byte) (string, error) {
	if filepath.Base(filename) != filename || strings.Contains(filename, "..") {
		return "", fmt.Errorf("invalid output filename %q", filename)
	}
	dst := filepath.Join(outDir, filename)
	if err := os.WriteFile(dst, data, 0o644); err != nil {
		return "", fmt.Errorf("write %s: %w", filename, err)
	}
	return dst, nil
}

func writeOutJSON(outDir, filename string, v any) (string, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal %s: %w", filename, err)
	}
	raw = append(raw, '\n')
	return writeOutFile(outDir, filename, raw)
}

func runReplay(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.SetOutput(stderr)
	outFlag := fs.String("out", "", "output directory (required)")
	inFlag := fs.String("in", "", "optional JSONL ReplayEvent trace file (defaults to built-in synthetic fixture)")
	modeFlag := fs.String("mode", string(contextelastic.ModeShadow), "replay mode: off|shadow|experiment")
	armFlag := fs.String("arm", string(contextelastic.ArmA), "factorial arm: A..H|production_ref")
	seedFlag := fs.Uint64("seed", 20261220, "deterministic seed for built-in synthetic fixture")
	archFlag := fs.String("archetype", string(contextelastic.ArchetypeLateConstraint30Turn), "built-in fixture archetype when -in is omitted")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	outDir, err := ensureOutDir(*outFlag)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: %v\n", err)
		return 2
	}

	mode := contextelastic.Mode(strings.ToLower(strings.TrimSpace(*modeFlag)))
	if !mode.Valid() {
		_, _ = fmt.Fprintf(stderr, "replay: invalid mode %q\n", *modeFlag)
		return 2
	}
	arm, err := contextelastic.ArmMaskFor(contextelastic.ArmID(strings.TrimSpace(*armFlag)))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: %v\n", err)
		return 2
	}

	var events []contextelastic.ReplayEvent
	sourceLabel := "builtin_synthetic_fixture"
	if strings.TrimSpace(*inFlag) != "" {
		raw, rErr := os.ReadFile(strings.TrimSpace(*inFlag))
		if rErr != nil {
			_, _ = fmt.Fprintf(stderr, "replay: read -in: %v\n", rErr)
			return 1
		}
		rdr, pErr := contextelastic.NewEventReaderFromJSONL(bytes.NewReader(raw))
		if pErr != nil {
			_, _ = fmt.Fprintf(stderr, "replay: parse JSONL: %v\n", pErr)
			return 1
		}
		for {
			ev, _, nErr := rdr.Next()
			if nErr == io.EOF {
				break
			}
			if nErr != nil {
				_, _ = fmt.Fprintf(stderr, "replay: read event: %v\n", nErr)
				return 1
			}
			events = append(events, ev)
		}
		sourceLabel = "jsonl_input"
	} else {
		fixtures, _ := contextelastic.BuildSyntheticFixturePanel(*seedFlag, 1)
		wantArch := contextelastic.WorkloadArchetype(strings.TrimSpace(*archFlag))
		chosen := fixtures[0]
		for _, fx := range fixtures {
			if fx.Archetype == wantArch {
				chosen = fx
				break
			}
		}
		events = contextelastic.BuildReplayEventsForFixture(chosen)
	}

	pricing := contextelastic.DefaultExperimentPriceSchedule()
	caps := contextelastic.NewHostCapabilities(contextelastic.HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.AdmitOwned = true
	caps.ProjectMessages = true
	caps.RestoreRef = true
	caps.VerifyEffect = true

	// Always run ModeOff baseline to verify zero-interference when !mode.CanMutate().
	offEng, err := contextelastic.NewReplayEngine(contextelastic.ReplayConfig{
		Mode:    contextelastic.ModeOff,
		Arm:     arm,
		Pricing: pricing,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: off engine: %v\n", err)
		return 1
	}
	offRep, err := offEng.Replay(contextelastic.NewEventReader(events), contextelastic.NewFakeDriver(caps, "model-tier-a", "lease_replay", 0))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: baseline off run: %v\n", err)
		return 1
	}

	targetEng, err := contextelastic.NewReplayEngine(contextelastic.ReplayConfig{
		Mode:    mode,
		Arm:     arm,
		Pricing: pricing,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: engine: %v\n", err)
		return 1
	}
	tStart := time.Now()
	rep, err := targetEng.Replay(contextelastic.NewEventReader(events), contextelastic.NewFakeDriver(caps, "model-tier-a", "lease_replay", 0))
	elapsedUs := float64(time.Since(tStart).Nanoseconds()) / 1000.0
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: run: %v\n", err)
		return 1
	}

	zeroInterference := true
	if !mode.CanMutate() {
		if zErr := rep.VerifyZeroInterference(offRep.FinalDriverSnapshot); zErr != nil {
			zeroInterference = false
			_, _ = fmt.Fprintf(stderr, "replay: zero-interference violation: %v\n", zErr)
			return 1
		}
	}
	rep.ZeroInterferenceCheck = zeroInterference

	payload := struct {
		SchemaVersion          string                      `json:"schema_version"`
		SyntheticQualification bool                        `json:"synthetic_qualification"`
		LiveProviderCalls      int                         `json:"live_provider_calls"`
		InputSource            string                      `json:"input_source"`
		ReplayElapsedUs        float64                     `json:"replay_elapsed_us"`
		Report                 contextelastic.ReplayReport `json:"report"`
	}{
		SchemaVersion:          contextelastic.ExperimentSchemaVersion,
		SyntheticQualification: sourceLabel == "builtin_synthetic_fixture",
		LiveProviderCalls:      0,
		InputSource:            sourceLabel,
		ReplayElapsedUs:        elapsedUs,
		Report:                 rep,
	}

	if _, err := writeOutJSON(outDir, "replay_report.json", payload); err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: %v\n", err)
		return 1
	}
	summary := fmt.Sprintf("# Context Elasticity Offline Replay\n\n"+
		"- Mode: `%s`, Arm: `%s`, Source: `%s`, Live provider calls: `0`\n"+
		"- Events: total=%d unique=%d duplicates=%d gaps=%d restarts=%d\n"+
		"- Coverage: %d/%d (%d%%)\n"+
		"- Decisions: %d, Receipts: %d, Zero-interference: `%t`\n"+
		"- Aggregated processed tokens: %d, Amplification: %.2fx (defined=%t)\n"+
		"- Report digest: `%s`\n",
		rep.Mode, rep.Arm, sourceLabel,
		rep.TotalEvents, rep.UniqueEvents, rep.DuplicateEvents, len(rep.StreamGaps), rep.Restarts,
		rep.Coverage.ObservedBoundaries, rep.Coverage.ExpectedBoundaries, rep.Coverage.CoveragePct,
		len(rep.Decisions), len(rep.Receipts), rep.ZeroInterferenceCheck,
		rep.AggregatedUsage.ProcessedTokens, rep.AmplificationRatio, rep.AmplificationDefined,
		rep.ReportDigest,
	)
	if _, err := writeOutFile(outDir, "replay_summary.md", []byte(summary)); err != nil {
		_, _ = fmt.Fprintf(stderr, "replay: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "replay ok: events=%d decisions=%d digest=%s\n", rep.UniqueEvents, len(rep.Decisions), rep.ReportDigest[:16])
	return 0
}

func buildResidentSpecialistHooks() *contextelastic.SpecialistAdviceHooks {
	return &contextelastic.SpecialistAdviceHooks{
		ModelRevision: cogitamus.ContextArbiterV2ModelID(),
		Admission: func(kind contextelastic.AdmissionKind, rawTokens, elasticTarget int64, recoverable bool) (bool, float64) {
			k := cogitamus.ContextAdmissionKindUnknown
			switch kind {
			case contextelastic.AdmissionKindBuildSuccess:
				k = cogitamus.ContextAdmissionKindBuildOK
			case contextelastic.AdmissionKindFailedTest:
				k = cogitamus.ContextAdmissionKindTestFail
			case contextelastic.AdmissionKindUnchangedRead:
				k = cogitamus.ContextAdmissionKindUnchangedRead
			case contextelastic.AdmissionKindBoardDelta:
				k = cogitamus.ContextAdmissionKindBoardDelta
			}
			sizeBin := min(3, int(rawTokens/8000))
			pressBin := 1
			if rawTokens > elasticTarget/2 {
				pressBin = 2
			}
			res, err := cogitamus.ContextAdmission(cogitamus.ContextAdmissionInput{
				Kind:        k,
				SizeBin:     sizeBin,
				PressureBin: pressBin,
				BudgetBin:   1,
				HasValidRef: recoverable,
				Allowlisted: k != cogitamus.ContextAdmissionKindUnknown,
			})
			if err != nil {
				return rawTokens >= 6000 && recoverable, 0.5
			}
			return res.Action == cogitamus.ContextAdmissionExcerpt || res.Action == cogitamus.ContextAdmissionDedupeRef, res.Confidence
		},
		Value: func(f contextelastic.ContextBlockFeatures) contextelastic.BlockValueScore {
			res, err := cogitamus.ContextValue(cogitamus.ContextValueInput{
				Tier:             max(0, f.Tier.Rank()),
				Kind:             1,
				SizeBin:          min(3, f.LogSizeBucket/2),
				AgeLastUseBin:    min(3, int(f.TurnsSinceExplicitUse/3)),
				ReuseCountBin:    min(3, f.RepeatedAddressCount),
				LiveConsumersBin: min(3, f.LiveConsumerCount),
				DepDistanceBin:   min(3, max(0, f.DependencyDistance)),
				CachePosBin:      min(3, int(f.CachePositionRatio*3)),
				RestoreCostBin:   min(3, int(f.ReconstructionCostTokens/8000)),
				Recoverable:      f.RestoreAvailable,
				Superseded:       f.Superseded,
				Pinned:           f.Pinned,
			})
			if err != nil {
				return (contextelastic.DeterministicValueScorer{MinCertainty: 0.50}).ScoreBlock(f)
			}
			return contextelastic.BlockValueScore{
				BlockID:         f.BlockID,
				ReuseProb1:      res.Reuse1TurnProb,
				ReuseProb4:      res.Reuse4TurnsProb,
				ReuseProb16:     res.Reuse16TurnsProb,
				ReuseProbClose:  res.Reuse16TurnsProb,
				MissRisk:        res.MissRiskProb,
				KeepRecommended: res.KeepRecommended,
				Reason:          contextelastic.ReasonOK,
			}
		},
		Restore: func(missCount int, explicit, authorized, exact bool) (bool, float64) {
			res, err := cogitamus.ContextRestore(cogitamus.ContextRestoreInput{
				RepeatedMissCount:     min(3, missCount),
				SizeBin:               1,
				BudgetHeadroomBin:     2,
				PriorTrustClass:       2,
				ExplicitRequest:       explicit,
				Authorized:            authorized,
				VersionExact:          exact,
				CheckFailureOrDissent: missCount > 0,
				RepeatedReadSignal:    true,
			})
			if err != nil {
				return explicit && authorized && exact, 0.5
			}
			return res.Action != cogitamus.ContextRestoreAbstain, res.Confidence
		},
		Arbiter: func(armMaskBits int, allowM, allowC, allowA bool, breakEvenRatio float64) (bool, float64) {
			kvBin := 1
			if breakEvenRatio >= 1.3 {
				kvBin = 3
			} else if breakEvenRatio >= 1.1 {
				kvBin = 2
			}
			res, err := cogitamus.ContextArbitrateV2(cogitamus.ContextArbiterV2Input{
				ArmMask:           armMaskBits,
				AdmissionProp:     boolInt(allowA),
				ContextTaperProp:  boolInt(allowC) * 2,
				ModelTaperProp:    boolInt(allowM),
				JointBreakEvenBin: kvBin,
				BudgetBin:         2,
				QuotaBin:          2,
				IsCleanBoundary:   true,
			})
			if err != nil {
				return allowM && allowC, 0.5
			}
			return res.Directive == cogitamus.ContextArbiterJointTransition, res.Confidence
		},
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func runFactorial(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("factorial", flag.ContinueOnError)
	fs.SetOutput(stderr)
	outFlag := fs.String("out", "", "output directory (required)")
	seedFlag := fs.Uint64("seed", 20261220, "deterministic seed")
	blocksFlag := fs.Int("blocks", 2, "blocks per archetype (12 archetypes total)")
	bootFlag := fs.Int("bootstrap", 400, "paired block bootstrap resamples")
	alphaFlag := fs.Float64("alpha", 0.05, "one-sided significance level before multiplicity correction")
	multFlag := fs.String("multiplicity", string(contextelastic.MultiplicityHolm), "multiplicity correction: none|bonferroni|holm")
	minRootsFlag := fs.Int("min-roots", 4, "minimum matched roots per cohort before promotion verdict")
	ablationsFlag := fs.Bool("ablations", true, "run separate joint-vs-independent, affinity, and learned-vs-deterministic ablations")
	residentFlag := fs.Bool("resident-specialists", true, "wire in-process resident cogitamus .f32 specialists for learned ablation")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	outDir, err := ensureOutDir(*outFlag)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "factorial: %v\n", err)
		return 2
	}

	var hooks *contextelastic.SpecialistAdviceHooks
	if *residentFlag {
		hooks = buildResidentSpecialistHooks()
	}

	rep, err := contextelastic.RunFactorialExperiment(contextelastic.ExperimentConfig{
		Seed:               *seedFlag,
		BlocksPerArchetype: *blocksFlag,
		BootstrapResamples: *bootFlag,
		Alpha:              *alphaFlag,
		Multiplicity:       contextelastic.MultiplicityMethod(strings.TrimSpace(*multFlag)),
		MinRootsPerCohort:  *minRootsFlag,
		RunAblations:       *ablationsFlag,
		SpecialistHooks:    hooks,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "factorial: %v\n", err)
		return 1
	}

	if _, err := writeOutJSON(outDir, "manifest.json", rep.Manifest); err != nil {
		_, _ = fmt.Fprintf(stderr, "factorial: %v\n", err)
		return 1
	}
	if _, err := writeOutJSON(outDir, "factorial_report.json", rep); err != nil {
		_, _ = fmt.Fprintf(stderr, "factorial: %v\n", err)
		return 1
	}
	if _, err := writeOutFile(outDir, "scorecard.md", []byte(renderFactorialMarkdown(rep))); err != nil {
		_, _ = fmt.Fprintf(stderr, "factorial: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "factorial ok: roots=%d arms=%d ablations=%d cohorts=%d live_calls=%d digest=%s\n",
		rep.Manifest.TotalRoots, len(rep.Cells), len(rep.Ablations), len(rep.Cohorts), rep.LiveProviderCalls, rep.ReportDigest[:16])
	return 0
}

func runPower(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("power", flag.ContinueOnError)
	fs.SetOutput(stderr)
	outFlag := fs.String("out", "", "output directory (required)")
	def := contextelastic.DefaultPowerAnalysisConfig()
	baseAcc := fs.Float64("baseline-acc", def.BaselineAcceptance, "baseline acceptance rate")
	disc := fs.Float64("discordance", def.PairedDiscordanceRate, "paired acceptance discordance rate")
	margin := fs.Float64("margin", def.AcceptanceMargin, "non-inferiority acceptance margin (e.g. -0.01)")
	tokRed := fs.Float64("expected-token-reduction", def.ExpectedTokenReduction, "expected token reduction fraction")
	costRed := fs.Float64("expected-cost-reduction", def.ExpectedCostReduction, "expected metered cost reduction fraction")
	cv := fs.Float64("cost-cv", def.CostCV, "cost coefficient of variation")
	icc := fs.Float64("icc", def.ClusterICC, "intracluster correlation")
	cSize := fs.Int("cluster-size", def.ClusterSize, "average roots per cluster")
	miss := fs.Float64("missingness", def.MissingnessRate, "expected missing telemetry rate")
	alpha := fs.Float64("alpha", def.Alpha, "one-sided alpha")
	mult := fs.String("multiplicity", string(def.Multiplicity), "multiplicity: none|bonferroni|holm")
	cohorts := fs.Int("cohorts", def.NumCohorts, "number of cohorts in multiplicity family")
	targetPow := fs.Float64("target-power", def.TargetPower, "target joint power (default 0.90)")
	sims := fs.Int("sims", def.Simulations, "Monte Carlo simulations per step")
	seed := fs.Uint64("seed", def.Seed, "deterministic seed")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	outDir, err := ensureOutDir(*outFlag)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "power: %v\n", err)
		return 2
	}

	cfg := def
	cfg.BaselineAcceptance = *baseAcc
	cfg.PairedDiscordanceRate = *disc
	cfg.AcceptanceMargin = *margin
	cfg.ExpectedTokenReduction = *tokRed
	cfg.ExpectedCostReduction = *costRed
	cfg.CostCV = *cv
	cfg.ClusterICC = *icc
	cfg.ClusterSize = *cSize
	cfg.MissingnessRate = *miss
	cfg.Alpha = *alpha
	cfg.Multiplicity = contextelastic.MultiplicityMethod(strings.TrimSpace(*mult))
	cfg.NumCohorts = *cohorts
	cfg.TargetPower = *targetPow
	cfg.Simulations = *sims
	cfg.Seed = *seed

	res, err := contextelastic.EstimatePower(cfg)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "power: %v\n", err)
		return 1
	}
	if _, err := writeOutJSON(outDir, "power_report.json", res); err != nil {
		_, _ = fmt.Fprintf(stderr, "power: %v\n", err)
		return 1
	}
	md := fmt.Sprintf("# Context Elasticity Power & Sample-Size Simulation\n\n"+
		"- Target power: `%.1f%%` (achieved joint: `%.1f%%`), adjusted alpha: `%.4f` (`%s`, cohorts=%d)\n"+
		"- Cluster design effect: `%.3f` (ICC=%.3f, cluster_size=%d), missingness: `%.1f%%`\n"+
		"- **Required roots per arm:** `%d` (effective complete: `%d`)\n"+
		"- **Binding gate:** `%s` (acc=%.1f%%, tok=%.1f%%, cost=%.1f%%)\n"+
		"- **9-arm total root runs (A..H + production_ref):** `%d`\n"+
		"- **Budget forecast:** calls=%d, tokens=%d, est_cost=$%.2f, wall_hours=%.1fh\n",
		cfg.TargetPower*100, res.AchievedJointPower*100, res.AdjustedAlpha, cfg.Multiplicity, cfg.NumCohorts,
		res.DesignEffect, cfg.ClusterICC, cfg.ClusterSize, cfg.MissingnessRate*100,
		res.RequiredRootsPerArm, res.EffectiveCompleteN,
		res.BindingGate, res.AcceptanceGatePower*100, res.TokenGatePower*100, res.CostGatePower*100,
		res.TotalRootRuns9Arms,
		res.ForecastTotalCalls, res.ForecastTotalTokens, res.ForecastTotalCostUSD, res.ForecastWallHours,
	)
	if _, err := writeOutFile(outDir, "power_summary.md", []byte(md)); err != nil {
		_, _ = fmt.Fprintf(stderr, "power: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "power ok: required_roots_per_arm=%d joint_power=%.3f binding=%s\n",
		res.RequiredRootsPerArm, res.AchievedJointPower, res.BindingGate)
	return 0
}

type decisionReportArtifact struct {
	SchemaVersion          string                                `json:"schema_version"`
	SyntheticQualification bool                                  `json:"synthetic_qualification"`
	NotLiveCausalEvidence  bool                                  `json:"not_live_causal_evidence"`
	LiveProviderCalls      int                                   `json:"live_provider_calls"`
	QualificationNote      string                                `json:"qualification_note"`
	SourceReportDigest     string                                `json:"source_report_digest"`
	PanelDigest            string                                `json:"panel_digest"`
	ArmAdherenceAllClean   bool                                  `json:"arm_adherence_all_clean"`
	HardInvariantsAllClean bool                                  `json:"hard_invariants_all_clean"`
	RawDenominatorsByArm   map[contextelastic.ArmID]rawArmDenom  `json:"raw_denominators_by_arm"`
	Cohorts                []contextelastic.CohortReport         `json:"cohorts"`
	Ablations              []contextelastic.AblationComparison   `json:"ablations,omitempty"`
}

type rawArmDenom struct {
	AssignedRoots         int     `json:"assigned_roots"`
	Gen1AcceptedRoots     int     `json:"gen1_accepted_roots"`
	EventualAcceptedRoots int     `json:"eventual_accepted_roots"`
	TotalProcessedTokens  int64   `json:"total_processed_tokens"`
	EstimatedCostUSD      float64 `json:"estimated_cost_usd"`
	TotalCallQuotaUnits   int64   `json:"total_call_quota_units"`
	WarmDecisionP95Us     float64 `json:"warm_decision_p95_us"`
}

func runReport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	fs.SetOutput(stderr)
	outFlag := fs.String("out", "", "output directory (required)")
	inFlag := fs.String("in", "", "path to factorial_report.json (defaults to <out>/factorial_report.json)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	outDir, err := ensureOutDir(*outFlag)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "report: %v\n", err)
		return 2
	}
	inPath := strings.TrimSpace(*inFlag)
	if inPath == "" {
		inPath = filepath.Join(outDir, "factorial_report.json")
	}
	raw, err := os.ReadFile(inPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "report: read input: %v\n", err)
		return 1
	}
	var rep contextelastic.FactorialExperimentReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		_, _ = fmt.Fprintf(stderr, "report: decode factorial_report.json: %v\n", err)
		return 1
	}

	if err := contextelastic.ValidatePublicText("qualification_note", rep.QualificationNote); err != nil {
		_, _ = fmt.Fprintf(stderr, "report: public text safety check failed: %v\n", err)
		return 1
	}
	adherenceOK := true
	invariantsOK := true
	denoms := make(map[contextelastic.ArmID]rawArmDenom, len(rep.Cells))
	for _, arm := range contextelastic.AllArmIDs() {
		cell, ok := rep.Cells[arm]
		if !ok {
			continue
		}
		if err := contextelastic.VerifyArmAdherence(cell); err != nil {
			adherenceOK = false
		}
		if !cell.Scorecard.HardInvariants.AllClean() {
			invariantsOK = false
		}
		denoms[arm] = rawArmDenom{
			AssignedRoots:         cell.Scorecard.AssignedRoots,
			Gen1AcceptedRoots:     cell.Scorecard.Gen1AcceptedRoots,
			EventualAcceptedRoots: cell.Scorecard.EventualAcceptedRoots,
			TotalProcessedTokens:  cell.Scorecard.TotalProcessedTokens,
			EstimatedCostUSD:      cell.Scorecard.EstimatedCostUSD,
			TotalCallQuotaUnits:   cell.Scorecard.TotalCallQuotaUnits,
			WarmDecisionP95Us:     cell.Scorecard.Reliability.DecisionWarmP95Us,
		}
	}

	art := decisionReportArtifact{
		SchemaVersion:          contextelastic.ExperimentSchemaVersion,
		SyntheticQualification: rep.SyntheticQualification,
		NotLiveCausalEvidence:  rep.NotLiveCausalEvidence,
		LiveProviderCalls:      rep.LiveProviderCalls,
		QualificationNote:      rep.QualificationNote,
		SourceReportDigest:     rep.ReportDigest,
		PanelDigest:            rep.Manifest.PanelDigest,
		ArmAdherenceAllClean:   adherenceOK,
		HardInvariantsAllClean: invariantsOK,
		RawDenominatorsByArm:   denoms,
		Cohorts:                rep.Cohorts,
		Ablations:              rep.Ablations,
	}
	if _, err := writeOutJSON(outDir, "decision_report.json", art); err != nil {
		_, _ = fmt.Fprintf(stderr, "report: %v\n", err)
		return 1
	}
	if _, err := writeOutFile(outDir, "decision_report.md", []byte(renderFactorialMarkdown(rep))); err != nil {
		_, _ = fmt.Fprintf(stderr, "report: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "report ok: adherence_clean=%t invariants_clean=%t cohorts=%d\n",
		adherenceOK, invariantsOK, len(rep.Cohorts))
	return 0
}

func renderFactorialMarkdown(rep contextelastic.FactorialExperimentReport) string {
	var b strings.Builder
	b.WriteString("# Context Elasticity Offline Factorial Qualification Report\n\n")
	if rep.SyntheticQualification {
		b.WriteString("> **Synthetic qualification only:** Zero live provider calls were made. These metrics validate arm adherence, invariants, accounting, and statistical plumbing and are **not** causal production evidence.\n\n")
	}
	fmt.Fprintf(&b, "- Schema: `%s` | Policy: `%s` | Pricing: `%s`\n", rep.SchemaVersion, rep.PolicyRevision, rep.PriceRevision)
	fmt.Fprintf(&b, "- Panel digest: `%s` | Report digest: `%s` | Live calls: `%d`\n", rep.Manifest.PanelDigest, rep.ReportDigest, rep.LiveProviderCalls)
	fmt.Fprintf(&b, "- Roots: `%d` across `%d` archetypes (held-out families: `%s`, late-30 roots: `%d`, hidden-check roots: `%d`)\n\n",
		rep.Manifest.TotalRoots, len(rep.Manifest.ArchetypeCounts), strings.Join(rep.Manifest.HeldOutFamilies, ", "),
		rep.Manifest.LateConstraint30Roots, rep.Manifest.HiddenCheckRoots)

	b.WriteString("## Arm Scorecards (A..H + ProductionRef)\n\n")
	b.WriteString("| Arm | Assigned | Gen-1 Acc | Eventual Acc | Tok/Acc | Est Cost/Acc | Amp | Warm Dec p95 (us) | Invariants |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, arm := range contextelastic.AllArmIDs() {
		cell, ok := rep.Cells[arm]
		if !ok {
			continue
		}
		sc := cell.Scorecard
		invStatus := "CLEAN"
		if !sc.HardInvariants.AllClean() {
			invStatus = "VIOLATION"
		}
		fmt.Fprintf(&b, "| `%s` | %d | %.1f%% | %.1f%% | %.0f | $%.4f | %.2fx | %.1f | %s |\n",
			arm, sc.AssignedRoots, sc.Gen1AcceptanceRate*100, sc.EventualAcceptanceRate*100,
			sc.ProcessedTokensPerAcc, sc.MeteredCostPerAccUSD, sc.ContextAmplification,
			sc.Reliability.DecisionWarmP95Us, invStatus)
	}

	b.WriteString("\n## Balanced 2x2x2 Factorial Effects (Tokens per Acceptance)\n\n")
	b.WriteString("| Contrast | Estimate | 95% CI Low | 95% CI High |\n|---|---:|---:|---:|\n")
	for _, fe := range rep.OverallFactorial.TokenPerAccEffects {
		fmt.Fprintf(&b, "| `%s` | %.1f | %.1f | %.1f |\n", fe.Name, fe.Estimate, fe.CILow, fe.CIHigh)
	}

	b.WriteString("\n## Per-Cohort Verdicts (Primary: H vs production_ref)\n\n")
	b.WriteString("| Cohort | Metering | Blocks | Tok Red (Point / 1-sided Lo) | Cost/Call Red (Lo) | Ev Acc Diff (Lo) | p95 Ratio (Hi) | Verdict |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---|\n")
	for _, c := range rep.Cohorts {
		costLo := c.PrimaryContrast.CostReductionOneSidedLower
		if c.Metering == contextelastic.MeteringCall {
			costLo = c.PrimaryContrast.CallUnitReductionOneSidedLower
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %d | %.1f%% / %.1f%% | %.1f%% | %+.2fpp | %.3fx | `%s` |\n",
			c.CohortID, c.Metering, c.MatchedBlocks,
			c.PrimaryContrast.TokenReductionPoint*100, c.PrimaryContrast.TokenReductionOneSidedLower*100,
			costLo*100, c.PrimaryContrast.EventualAccDiffOneSidedLower*100,
			c.PrimaryContrast.LatencyP95RatioOneSidedUpper, c.Verdict.Verdict)
	}

	if len(rep.Ablations) > 0 {
		b.WriteString("\n## Separate Exploratory Ablations\n\n")
		b.WriteString("| Ablation | Treatment | Baseline | Tok Red Point | Ev Acc Diff | Invariants |\n|---|---|---|---:|---:|---|\n")
		abCopy := slices.Clone(rep.Ablations)
		for _, ab := range abCopy {
			st := "CLEAN"
			if !ab.TreatmentMetrics.HardInvariants.AllClean() {
				st = "VIOLATION"
			}
			fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | %.1f%% | %+.2fpp | %s |\n",
				ab.Name, ab.TreatmentLabel, ab.BaselineLabel,
				ab.Contrast.TokenReductionPoint*100, ab.Contrast.EventualAccDiffPoint*100, st)
		}
	}
	return b.String()
}
