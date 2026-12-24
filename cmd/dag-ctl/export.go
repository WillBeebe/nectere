package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/htmlexport"
)

const (
	exportExitOK    = 0
	exportExitError = 1
	exportExitUsage = 2
)

type exportMode string

const (
	exportModeNone     exportMode = ""
	exportModeHTML     exportMode = "html"
	exportModeValidate exportMode = "validate"
	exportModeRepro    exportMode = "repro"
	exportModeDemo     exportMode = "demo"
)

type exportMultiFlag []string

func (m *exportMultiFlag) String() string {
	return strings.Join(*m, ",")
}

func (m *exportMultiFlag) Set(value string) error {
	*m = append(*m, value)
	return nil
}

func cmdExport(args []string) {
	if code := runExport(args, os.Stdin, os.Stdout, os.Stderr); code != exportExitOK {
		os.Exit(code)
	}
}

func exportUsage(w io.Writer) {
	fmt.Fprintln(w, "dag-ctl export — offline strict-CSP HTML audit console and agent-report/v1 validator")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  dag-ctl export --html [flags] [report.json ...]")
	fmt.Fprintln(w, "  dag-ctl export --validate [flags] [report.json ...]")
	fmt.Fprintln(w, "  dag-ctl export --repro [flags] [capsule-or-report ...]")
	fmt.Fprintln(w, "  dag-ctl export --demo")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Flags (both -flag and --flag accepted):")
	fmt.Fprintln(w, "  -html                  Render standalone strict-CSP offline HTML dashboard")
	fmt.Fprintln(w, "  -validate              Validate inputs and emit agent-report/v1 or text diagnostics")
	fmt.Fprintln(w, "  -repro                 Inspect/render Speculum reproduction capsules and reports")
	fmt.Fprintln(w, "  -demo                  Run offline synthetic escaping & ingestion self-check")
	fmt.Fprintln(w, "  -dir PATH              Scan directory for regular *.json reports (repeatable)")
	fmt.Fprintln(w, "  -speculum-dir PATH     Scan directory for .speculum capsules or JSON reports (repeatable)")
	fmt.Fprintln(w, "  -capsule PATH          Ingest standalone .speculum ZIP or Speculum JSON (repeatable)")
	fmt.Fprintln(w, "  -speculum PATH         Alias for -capsule (repeatable)")
	fmt.Fprintln(w, "  -verification PATH     Read legatus/verification-map/v1 file (repeatable)")
	fmt.Fprintln(w, "  -stdin                 Read one agent-report/v1 JSON object from stdin")
	fmt.Fprintln(w, "  -out, -o PATH          Output HTML file path (default legatus-dashboard.html for --html)")
	fmt.Fprintln(w, "  -title TEXT            Custom dashboard heading")
	fmt.Fprintln(w, "  -dedupe POLICY         Duplicate project policy: keep|first|last (default keep)")
	fmt.Fprintln(w, "  -strict                Abort HTML/repro output before writing if any input fails")
	fmt.Fprintln(w, "  -no-duplicates         Fail if duplicate project reports are detected")
	fmt.Fprintln(w, "  -strict-events         Enforce signed nexum/event/v1 chains & action-expiry digest pins")
	fmt.Fprintln(w, "  -at RFC3339            Pin UTC evaluation timestamp for deterministic expiry/render")
	fmt.Fprintln(w, "  -allow-empty           Allow zero input sources without error")
	fmt.Fprintln(w, "  -self-report PATH      Write agent-report/v1 self-report JSON file (0600 atomic)")
	fmt.Fprintln(w, "  -format FMT            Validation/repro output format: json|text (default json)")
}

func runExport(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		exportUsage(stderr)
		return exportExitUsage
	}

	preselected := exportModeNone
	parseArgs := args
	switch args[0] {
	case "-h", "-help", "--help", "help":
		exportUsage(stdout)
		return exportExitOK
	case "html", "render":
		preselected = exportModeHTML
		parseArgs = args[1:]
	case "validate":
		preselected = exportModeValidate
		parseArgs = args[1:]
	case "repro":
		preselected = exportModeRepro
		parseArgs = args[1:]
	case "demo":
		preselected = exportModeDemo
		parseArgs = args[1:]
	}

	fs := flag.NewFlagSet("dag-ctl export", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		modeHTML     bool
		modeValidate bool
		modeRepro    bool
		modeDemo     bool

		dirs         exportMultiFlag
		verFiles     exportMultiFlag
		capsules     exportMultiFlag
		speculumDirs exportMultiFlag
		useStdin     bool

		outPath    string
		outAlias   string
		title      string
		dedupeRaw  string
		strict     bool
		noDupes    bool
		strictEv   bool
		atRaw      string
		allowEmpty bool
		selfRep    string
		format     string
	)

	fs.BoolVar(&modeHTML, "html", false, "render offline strict-CSP HTML dashboard")
	fs.BoolVar(&modeValidate, "validate", false, "validate inputs offline")
	fs.BoolVar(&modeRepro, "repro", false, "inspect/render Speculum reproduction explorer")
	fs.BoolVar(&modeDemo, "demo", false, "run offline synthetic demo self-check")

	fs.Var(&dirs, "dir", "scan directory for *.json files (repeatable)")
	fs.Var(&verFiles, "verification", "read legatus/verification-map/v1 file (repeatable)")
	fs.Var(&capsules, "capsule", "read .speculum ZIP or Speculum JSON file (repeatable)")
	fs.Var(&capsules, "speculum", "alias for -capsule (repeatable)")
	fs.Var(&speculumDirs, "speculum-dir", "scan directory for .speculum or *.json Speculum files (repeatable)")
	fs.BoolVar(&useStdin, "stdin", false, "read single report JSON from stdin")

	fs.StringVar(&outPath, "out", "", "output HTML file path")
	fs.StringVar(&outAlias, "o", "", "output HTML file path (shorthand)")
	fs.StringVar(&title, "title", "", "custom dashboard title")
	fs.StringVar(&dedupeRaw, "dedupe", string(htmlexport.DedupeKeep), "duplicate handling policy (keep|first|last)")
	fs.BoolVar(&strict, "strict", false, "fail if any input is invalid")
	fs.BoolVar(&noDupes, "no-duplicates", false, "fail if duplicate project reports are found")
	fs.BoolVar(&strictEv, "strict-events", false, "enforce signed nexum/event/v1 chains & action-expiry checks")
	fs.StringVar(&atRaw, "at", "", "explicit RFC3339 evaluation timestamp")
	fs.BoolVar(&allowEmpty, "allow-empty", false, "allow zero inputs")
	fs.StringVar(&selfRep, "self-report", "", "write agent-report/v1 self-report JSON file")
	fs.StringVar(&format, "format", "json", "output format for validate/repro (json|text)")

	if err := fs.Parse(parseArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			exportUsage(stdout)
			return exportExitOK
		}
		return exportExitUsage
	}

	if outPath != "" && outAlias != "" && outPath != outAlias {
		fmt.Fprintf(stderr, "dag-ctl export: conflicting -out (%q) and -o (%q) values\n", outPath, outAlias)
		return exportExitUsage
	}
	if outPath == "" {
		outPath = outAlias
	}

	selectedModes := make([]exportMode, 0, 4)
	if preselected != exportModeNone {
		selectedModes = append(selectedModes, preselected)
	}
	if modeHTML && preselected != exportModeHTML {
		selectedModes = append(selectedModes, exportModeHTML)
	}
	if modeValidate && preselected != exportModeValidate {
		selectedModes = append(selectedModes, exportModeValidate)
	}
	if modeRepro && preselected != exportModeRepro {
		selectedModes = append(selectedModes, exportModeRepro)
	}
	if modeDemo && preselected != exportModeDemo {
		selectedModes = append(selectedModes, exportModeDemo)
	}
	if len(selectedModes) == 0 {
		fmt.Fprintln(stderr, "dag-ctl export: specify one of --html, --validate, --repro, or --demo")
		exportUsage(stderr)
		return exportExitUsage
	}
	if len(selectedModes) > 1 {
		fmt.Fprintf(stderr, "dag-ctl export: mutually exclusive modes requested: %v\n", selectedModes)
		return exportExitUsage
	}
	mode := selectedModes[0]

	var (
		hasEvalAt bool
		evalAt    time.Time
	)
	if strings.TrimSpace(atRaw) != "" {
		t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(atRaw))
		if err != nil {
			fmt.Fprintf(stderr, "dag-ctl export: invalid -at RFC3339 timestamp %q: %v\n", atRaw, err)
			return exportExitUsage
		}
		evalAt = t.UTC()
		hasEvalAt = true
	} else {
		evalAt = time.Now().UTC()
	}

	switch mode {
	case exportModeDemo:
		return runExportDemo(fs.Args(), format, stdout, stderr)

	case exportModeValidate:
		return runExportValidate(exportValidateOpts{
			dirs:         dirs,
			verFiles:     verFiles,
			capsules:     capsules,
			speculumDirs: speculumDirs,
			files:        fs.Args(),
			useStdin:     useStdin,
			noDupes:      noDupes,
			strictEvents: strictEv,
			hasEvalAt:    hasEvalAt,
			evalAt:       evalAt,
			allowEmpty:   allowEmpty,
			format:       format,
		}, stdin, stdout, stderr)

	case exportModeHTML:
		if strings.TrimSpace(outPath) == "" {
			outPath = "legatus-dashboard.html"
		}
		return runExportHTML(exportHTMLOpts{
			dirs:         dirs,
			verFiles:     verFiles,
			capsules:     capsules,
			speculumDirs: speculumDirs,
			files:        fs.Args(),
			useStdin:     useStdin,
			outPath:      outPath,
			title:        title,
			dedupeRaw:    dedupeRaw,
			strict:       strict,
			noDupes:      noDupes,
			strictEvents: strictEv,
			hasEvalAt:    hasEvalAt,
			evalAt:       evalAt,
			allowEmpty:   allowEmpty,
			selfRepPath:  selfRep,
		}, stdin, stdout, stderr)

	case exportModeRepro:
		return runExportRepro(exportReproOpts{
			dirs:         dirs,
			capsules:     capsules,
			speculumDirs: speculumDirs,
			files:        fs.Args(),
			useStdin:     useStdin,
			outPath:      outPath,
			title:        title,
			strict:       strict,
			hasEvalAt:    hasEvalAt,
			evalAt:       evalAt,
			allowEmpty:   allowEmpty,
			selfRepPath:  selfRep,
			format:       format,
		}, stdin, stdout, stderr)

	default:
		return exportExitUsage
	}
}

func runExportDemo(posArgs []string, format string, stdout, stderr io.Writer) int {
	if len(posArgs) != 0 {
		fmt.Fprintln(stderr, "dag-ctl export --demo takes no positional arguments")
		return exportExitUsage
	}
	if format != "" && format != "json" {
		fmt.Fprintf(stderr, "dag-ctl export --demo: unsupported -format %q (expected json)\n", format)
		return exportExitUsage
	}
	rep, err := htmlexport.RunDemo()
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --demo: %v\n", err)
		return exportExitError
	}
	enc, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --demo: marshal report: %v\n", err)
		return exportExitError
	}
	fmt.Fprintln(stdout, string(enc))
	if rep.Status == htmlexport.StatusError {
		return exportExitError
	}
	return exportExitOK
}

type exportHTMLOpts struct {
	dirs         []string
	verFiles     []string
	capsules     []string
	speculumDirs []string
	files        []string
	useStdin     bool
	outPath      string
	title        string
	dedupeRaw    string
	strict       bool
	noDupes      bool
	strictEvents bool
	hasEvalAt    bool
	evalAt       time.Time
	allowEmpty   bool
	selfRepPath  string
}

func runExportHTML(opts exportHTMLOpts, stdin io.Reader, stdout, stderr io.Writer) int {
	dedupe, err := htmlexport.ParseDedupePolicy(opts.dedupeRaw)
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --html: %v\n", err)
		return exportExitUsage
	}

	inputs, specInputs, hasSource, code, errMsg := gatherExportInputs(
		opts.dirs, opts.speculumDirs, opts.capsules, opts.files, opts.useStdin, stdin,
	)
	if code != exportExitOK {
		fmt.Fprintf(stderr, "dag-ctl export --html: %s\n", errMsg)
		return code
	}
	if !opts.allowEmpty && (!hasSource || (len(inputs) == 0 && len(specInputs) == 0)) {
		fmt.Fprintln(stderr, "dag-ctl export --html: no input files or -dir provided (pass -allow-empty to generate an empty console)")
		return exportExitUsage
	}

	verMaps, err := readVerificationMaps(opts.verFiles)
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --html: %v\n", err)
		return exportExitError
	}

	protectedDirs := append([]string(nil), opts.dirs...)
	protectedDirs = append(protectedDirs, opts.speculumDirs...)
	if err := validateExportOutputAliases(opts.outPath, opts.selfRepPath, protectedDirs, opts.verFiles, opts.capsules, inputs, specInputs); err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --html: %v\n", err)
		return exportExitError
	}

	ingestOpts := htmlexport.Options{
		Title:            opts.title,
		Dedupe:           dedupe,
		SpeculumInputs:   specInputs,
		VerificationMaps: verMaps,
	}
	if opts.hasEvalAt {
		t := opts.evalAt
		ingestOpts.Now = func() time.Time { return t }
	}
	data := htmlexport.Ingest(inputs, ingestOpts)

	if opts.strict && data.Counts.Invalid > 0 {
		fmt.Fprintf(stderr, "dag-ctl export --html: strict mode rejected %d invalid input(s)\n", data.Counts.Invalid)
		for _, inv := range data.Invalid {
			fmt.Fprintf(stderr, "  INVALID %s (%s): %s\n", inv.Provenance.Source, inv.Code, inv.Message)
		}
		return exportExitError
	}
	if opts.noDupes && data.Counts.Duplicates > 0 {
		fmt.Fprintf(stderr, "dag-ctl export --html: -no-duplicates rejected %d duplicate(s) (%d exact, %d conflict)\n",
			data.Counts.Duplicates, data.Counts.ExactDuplicates, data.Counts.ConflictingDuplicates)
		return exportExitError
	}
	if opts.strictEvents {
		evRes := htmlexport.ValidateDashboardEvents(data, opts.evalAt)
		if evRes.HasFailures() {
			evRes.Sort()
			printStrictEventIssues(stderr, evRes)
			return exportExitError
		}
	}

	htmlBytes, err := htmlexport.RenderHTMLFile(opts.outPath, data)
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --html: %v\n", err)
		return exportExitError
	}

	if strings.TrimSpace(opts.selfRepPath) != "" {
		selfRep, err := htmlexport.BuildSelfReport("render", data, opts.outPath, htmlBytes)
		if err != nil {
			fmt.Fprintf(stderr, "dag-ctl export --html: build self-report: %v\n", err)
			return exportExitError
		}
		if err := writeExportJSONFile(opts.selfRepPath, selfRep); err != nil {
			fmt.Fprintf(stderr, "dag-ctl export --html: write self-report: %v\n", err)
			return exportExitError
		}
	}

	sum := sha256.Sum256(htmlBytes)
	fmt.Fprintf(stdout, "rendered %s (%d bytes, sha256=%s, fleet=%s, valid=%d, duplicates=%d, invalid=%d)\n",
		opts.outPath, len(htmlBytes), hex.EncodeToString(sum[:12]), data.FleetStatus, data.Counts.Valid, data.Counts.Duplicates, data.Counts.Invalid)
	return exportExitOK
}

type exportValidateOpts struct {
	dirs         []string
	verFiles     []string
	capsules     []string
	speculumDirs []string
	files        []string
	useStdin     bool
	noDupes      bool
	strictEvents bool
	hasEvalAt    bool
	evalAt       time.Time
	allowEmpty   bool
	format       string
}

func runExportValidate(opts exportValidateOpts, stdin io.Reader, stdout, stderr io.Writer) int {
	if opts.format != "json" && opts.format != "text" {
		fmt.Fprintf(stderr, "dag-ctl export --validate: unsupported -format %q (allowed: json, text)\n", opts.format)
		return exportExitUsage
	}

	inputs, specInputs, hasSource, code, errMsg := gatherExportInputs(
		opts.dirs, opts.speculumDirs, opts.capsules, opts.files, opts.useStdin, stdin,
	)
	if code != exportExitOK {
		fmt.Fprintf(stderr, "dag-ctl export --validate: %s\n", errMsg)
		return code
	}
	if !opts.allowEmpty && (!hasSource || (len(inputs) == 0 && len(specInputs) == 0)) {
		fmt.Fprintln(stderr, "dag-ctl export --validate: no inputs provided (pass files, -dir, -stdin, or -allow-empty)")
		return exportExitUsage
	}

	verMaps, err := readVerificationMaps(opts.verFiles)
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --validate: %v\n", err)
		return exportExitError
	}

	t := opts.evalAt
	data := htmlexport.Ingest(inputs, htmlexport.Options{
		Dedupe:           htmlexport.DedupeKeep,
		SkipFormatting:   true,
		SpeculumInputs:   specInputs,
		VerificationMaps: verMaps,
		Now:              func() time.Time { return t },
	})

	var strictRes htmlexport.StrictValidationResult
	if opts.strictEvents {
		strictRes = htmlexport.ValidateDashboardEvents(data, opts.evalAt)
		strictRes.Sort()
	}

	passed := data.Counts.Invalid == 0 &&
		(!opts.noDupes || data.Counts.Duplicates == 0) &&
		(!opts.strictEvents || !strictRes.HasFailures())

	if opts.format == "text" {
		printValidateText(stdout, data, opts, strictRes)
		if !passed {
			return exportExitError
		}
		return exportExitOK
	}

	rep, err := buildValidateSelfReport(data, opts, strictRes, passed)
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --validate: marshal validation report: %v\n", err)
		return exportExitError
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --validate: marshal JSON: %v\n", err)
		return exportExitError
	}
	fmt.Fprintln(stdout, string(raw))
	if !passed {
		return exportExitError
	}
	return exportExitOK
}

func buildValidateSelfReport(
	data htmlexport.DashboardData,
	opts exportValidateOpts,
	strictRes htmlexport.StrictValidationResult,
	passed bool,
) (htmlexport.Report, error) {
	status := htmlexport.StatusOK
	if !passed {
		if data.Counts.Invalid > 0 || data.Counts.Error > 0 || len(strictRes.EventChainIssues) > 0 || len(strictRes.ActionExpiryIssues) > 0 {
			status = htmlexport.StatusError
		} else {
			status = htmlexport.StatusAttention
		}
	} else if data.Counts.Error > 0 || data.Counts.Attention > 0 || data.Counts.ConflictingDuplicates > 0 {
		status = htmlexport.StatusAttention
	}

	type dupInfo struct {
		Source        string `json:"source"`
		Project       string `json:"project"`
		DuplicateKind string `json:"duplicate_kind"`
		RetainedFrom  string `json:"retained_source,omitempty"`
	}
	var duplicates []dupInfo
	for _, r := range data.Reports {
		if r.DuplicateKind != htmlexport.DuplicateNone {
			duplicates = append(duplicates, dupInfo{
				Source:        r.Provenance.Source,
				Project:       r.Report.Project,
				DuplicateKind: string(r.DuplicateKind),
				RetainedFrom:  r.DuplicateOfSource,
			})
		}
	}

	resultObj := map[string]any{
		"mode":                  "validate",
		"passed":                passed,
		"fleet_status":          data.FleetStatus,
		"dedupe_policy":         data.DedupePolicy,
		"no_duplicates":         opts.noDupes,
		"strict_events":         opts.strictEvents,
		"total_inputs":          data.Counts.TotalInputs,
		"valid_reports":         data.Counts.Valid,
		"displayed_reports":     data.Counts.Displayed,
		"unique_projects":       data.Counts.UniqueProjects,
		"duplicate_reports":     data.Counts.Duplicates,
		"exact_duplicates":      data.Counts.ExactDuplicates,
		"conflicting_duplicates": data.Counts.ConflictingDuplicates,
		"invalid_reports":       data.Counts.Invalid,
		"status_counts": map[string]int{
			string(htmlexport.StatusOK):        data.Counts.OK,
			string(htmlexport.StatusAttention): data.Counts.Attention,
			string(htmlexport.StatusError):     data.Counts.Error,
		},
		"verification_counts": data.VerificationCounts,
		"projects":            data.Projects,
	}
	if opts.hasEvalAt {
		resultObj["eval_at"] = opts.evalAt.UTC().Format(time.RFC3339Nano)
	}
	if len(data.Invalid) > 0 {
		resultObj["invalid"] = data.Invalid
	}
	if len(duplicates) > 0 {
		resultObj["duplicates"] = duplicates
	}
	if opts.strictEvents {
		resultObj["checked_chains"] = strictRes.CheckedChains
		resultObj["checked_envelopes"] = strictRes.CheckedEnvelopes
		resultObj["checked_action_expiries"] = strictRes.CheckedActionExpiries
		if len(strictRes.EventChainIssues) > 0 {
			resultObj["event_chain_issues"] = strictRes.EventChainIssues
		}
		if len(strictRes.ActionExpiryIssues) > 0 {
			resultObj["action_expiry_issues"] = strictRes.ActionExpiryIssues
		}
	}
	if data.ReproductionSummary != nil && data.ReproductionSummary.Total > 0 {
		resultObj["reproduction_summary"] = data.ReproductionSummary
		resultObj["historical_comparisons"] = len(data.HistoricalComparisons)
	}

	rawRes, err := json.Marshal(resultObj)
	if err != nil {
		return htmlexport.Report{}, err
	}

	summary := fmt.Sprintf(
		"Validated %d input(s): %d valid across %d project(s), %d duplicate(s), %d invalid",
		data.Counts.TotalInputs, data.Counts.Valid, data.Counts.UniqueProjects, data.Counts.Duplicates, data.Counts.Invalid,
	)
	if opts.strictEvents {
		summary += fmt.Sprintf(", %d event chain issue(s), %d action expiry issue(s)",
			len(strictRes.EventChainIssues), len(strictRes.ActionExpiryIssues))
	}
	summary += "."

	return htmlexport.Report{
		Schema:  htmlexport.SchemaVersion,
		Project: htmlexport.ProjectName,
		Status:  status,
		Summary: summary,
		Result:  json.RawMessage(rawRes),
	}, nil
}

func printValidateText(w io.Writer, data htmlexport.DashboardData, opts exportValidateOpts, strictRes htmlexport.StrictValidationResult) {
	fmt.Fprintf(w, "validate: fleet=%s total=%d valid=%d projects=%d duplicates=%d invalid=%d strict_events=%t\n",
		data.FleetStatus, data.Counts.TotalInputs, data.Counts.Valid, data.Counts.UniqueProjects, data.Counts.Duplicates, data.Counts.Invalid, opts.strictEvents)
	for _, inv := range data.Invalid {
		fmt.Fprintf(w, "INVALID\t%s\t%s\t%s\n", inv.Provenance.Source, inv.Code, inv.Message)
	}
	for _, r := range data.Reports {
		if r.DuplicateKind != htmlexport.DuplicateNone {
			fmt.Fprintf(w, "DUPLICATE\t%s\t%s\t%s\tof=%s\n", r.Provenance.Source, r.Report.Project, r.DuplicateKind, r.DuplicateOfSource)
		}
	}
	for _, d := range data.SkippedDuplicates {
		fmt.Fprintf(w, "DUPLICATE\t%s\t%s\t%s\tof=%s\n", d.Provenance.Source, d.Project, d.DuplicateKind, d.RetainedSource)
	}
	printStrictEventIssues(w, strictRes)
}

func printStrictEventIssues(w io.Writer, strictRes htmlexport.StrictValidationResult) {
	for _, issue := range strictRes.EventChainIssues {
		fmt.Fprintf(w, "EVENT_CHAIN\t%s\t%s[%d]\t%s\n", issue.Source, issue.ChainPath, issue.Index, issue.Message)
	}
	for _, issue := range strictRes.ActionExpiryIssues {
		fmt.Fprintf(w, "ACTION_EXPIRY\t%s\t%s\t%s\t%s\t%s\n", issue.Source, issue.ItemPath, issue.Status, issue.Label, issue.Message)
	}
}

type exportReproOpts struct {
	dirs         []string
	capsules     []string
	speculumDirs []string
	files        []string
	useStdin     bool
	outPath      string
	title        string
	strict       bool
	hasEvalAt    bool
	evalAt       time.Time
	allowEmpty   bool
	selfRepPath  string
	format       string
}

func runExportRepro(opts exportReproOpts, stdin io.Reader, stdout, stderr io.Writer) int {
	if opts.format != "json" && opts.format != "text" {
		fmt.Fprintf(stderr, "dag-ctl export --repro: unsupported -format %q (allowed: json, text)\n", opts.format)
		return exportExitUsage
	}

	// Collect standalone capsules/speculum dirs, positional files, and optional stdin.
	specInputs := make([]htmlexport.Input, 0, len(opts.capsules)+len(opts.files)+1)
	for _, c := range opts.capsules {
		specInputs = append(specInputs, htmlexport.ReadSpeculumFileInput(c, htmlexport.DefaultMaxCapsuleBytes))
	}
	for _, d := range opts.speculumDirs {
		dirIn, err := htmlexport.ReadSpeculumDirInputs(d, htmlexport.DefaultMaxCapsuleBytes)
		if err != nil {
			fmt.Fprintf(stderr, "dag-ctl export --repro: %v\n", err)
			return exportExitError
		}
		specInputs = append(specInputs, dirIn...)
	}
	for _, p := range opts.files {
		specInputs = append(specInputs, htmlexport.ReadSpeculumFileInput(p, htmlexport.DefaultMaxCapsuleBytes))
	}
	for _, d := range opts.dirs {
		dirIn, err := htmlexport.ReadSpeculumDirInputs(d, htmlexport.DefaultMaxCapsuleBytes)
		if err != nil {
			fmt.Fprintf(stderr, "dag-ctl export --repro: %v\n", err)
			return exportExitError
		}
		specInputs = append(specInputs, dirIn...)
	}
	if opts.useStdin {
		if stdin == nil {
			fmt.Fprintln(stderr, "dag-ctl export --repro: stdin reader is nil")
			return exportExitError
		}
		specInputs = append(specInputs, htmlexport.ReadLimited(stdin, "<stdin>", htmlexport.DefaultMaxCapsuleBytes))
	}

	hasSource := len(opts.dirs) > 0 || len(opts.speculumDirs) > 0 || len(opts.capsules) > 0 || len(opts.files) > 0 || opts.useStdin
	if !opts.allowEmpty && (!hasSource || len(specInputs) == 0) {
		fmt.Fprintln(stderr, "dag-ctl export --repro: no capsule or report inputs provided (pass file paths, -dir, -stdin, or -allow-empty)")
		return exportExitUsage
	}

	protectedDirs := append([]string(nil), opts.dirs...)
	protectedDirs = append(protectedDirs, opts.speculumDirs...)
	if strings.TrimSpace(opts.outPath) != "" || strings.TrimSpace(opts.selfRepPath) != "" {
		if err := validateExportOutputAliases(opts.outPath, opts.selfRepPath, protectedDirs, nil, opts.capsules, nil, specInputs); err != nil {
			fmt.Fprintf(stderr, "dag-ctl export --repro: %v\n", err)
			return exportExitError
		}
	}

	title := opts.title
	if strings.TrimSpace(title) == "" {
		title = "Legatus — Speculum Reproduction Explorer"
	}
	ingestOpts := htmlexport.Options{
		Title:          title,
		Dedupe:         htmlexport.DedupeKeep,
		SpeculumInputs: specInputs,
		SkipFormatting: strings.TrimSpace(opts.outPath) == "",
	}
	if opts.hasEvalAt {
		t := opts.evalAt
		ingestOpts.Now = func() time.Time { return t }
	}
	data := htmlexport.Ingest(nil, ingestOpts)

	if opts.strict && data.Counts.Invalid > 0 {
		fmt.Fprintf(stderr, "dag-ctl export --repro: strict mode rejected %d invalid input(s):\n", data.Counts.Invalid)
		for _, inv := range data.Invalid {
			fmt.Fprintf(stderr, "  - [%s] %s: %s\n", inv.Code, inv.Provenance.Source, inv.Message)
		}
		return exportExitError
	}

	var htmlBytes []byte
	if strings.TrimSpace(opts.outPath) != "" {
		var err error
		htmlBytes, err = htmlexport.RenderHTMLFile(opts.outPath, data)
		if err != nil {
			fmt.Fprintf(stderr, "dag-ctl export --repro: %v\n", err)
			return exportExitError
		}
	}

	cleanOut := ""
	if strings.TrimSpace(opts.outPath) != "" {
		cleanOut = filepath.Clean(opts.outPath)
	}
	reproRep, err := buildExportReproReport(data, cleanOut, htmlBytes)
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --repro: build report: %v\n", err)
		return exportExitError
	}
	if strings.TrimSpace(opts.selfRepPath) != "" {
		if err := writeExportJSONFile(opts.selfRepPath, reproRep); err != nil {
			fmt.Fprintf(stderr, "dag-ctl export --repro: write self-report: %v\n", err)
			return exportExitError
		}
	}

	if opts.format == "text" {
		reproTotal := 0
		if data.ReproductionSummary != nil {
			reproTotal = data.ReproductionSummary.Total
		}
		fmt.Fprintf(stdout, "Speculum Reproductions: %d evaluation(s), %d historical target(s), %d invalid [fleet=%s]\n",
			reproTotal, len(data.HistoricalComparisons), data.Counts.Invalid, data.FleetStatus)
		if s := data.ReproductionSummary; s != nil {
			fmt.Fprintf(stdout, "  Verdicts: reproduced=%d signed_mismatch=%d unverifiable=%d unavailable=%d inconclusive=%d stale=%d expired=%d revoked=%d quorum_met=%d\n",
				s.Reproduced, s.SignedMismatch, s.Unverifiable, s.Unavailable, s.Inconclusive, s.Stale, s.Expired, s.Revoked, s.QuorumMet)
		}
		for _, r := range data.Reproductions {
			fmt.Fprintf(stdout, "  [%s] %s mode=%s source=%s", r.VerdictLabel(), r.DisplayTarget(), r.Method, r.Source)
			if r.HasQuorum() {
				fmt.Fprintf(stdout, " quorum=%d/%d", r.QuorumK, r.QuorumN)
			}
			if b := r.IndependenceBadge(); b != "" {
				fmt.Fprintf(stdout, " independence=%q", b)
			}
			if d := r.DisclosureBadge(); d != "" {
				fmt.Fprintf(stdout, " disclosure=%q", d)
			}
			fmt.Fprintln(stdout)
		}
		for _, h := range data.HistoricalComparisons {
			fmt.Fprintf(stdout, "  HISTORY %s (rev=%s): %d run(s), transition=%s, latest=%s",
				h.ArtifactName, h.SourceRevision, h.RunCount, h.Transition, h.LatestVerdict)
			if h.DigestFlip {
				fmt.Fprintf(stdout, " DIGEST_FLIP(%d)", h.DigestFlipCount)
			}
			if h.StateRegression {
				fmt.Fprintf(stdout, " REGRESSION")
			}
			if h.MethodChanged {
				fmt.Fprintf(stdout, " METHOD_CHANGED")
			}
			if h.EnvironmentChanged {
				fmt.Fprintf(stdout, " ENV_CHANGED")
			}
			fmt.Fprintln(stdout)
		}
		for _, inv := range data.Invalid {
			fmt.Fprintf(stdout, "  INVALID [%s] %s: %s\n", inv.Code, inv.Provenance.Source, inv.Message)
		}
		if len(htmlBytes) > 0 {
			fmt.Fprintf(stdout, "Rendered %s (%d bytes)\n", opts.outPath, len(htmlBytes))
		}
		if data.Counts.Invalid > 0 {
			return exportExitError
		}
		return exportExitOK
	}

	raw, err := json.MarshalIndent(reproRep, "", "  ")
	if err != nil {
		fmt.Fprintf(stderr, "dag-ctl export --repro: marshal report: %v\n", err)
		return exportExitError
	}
	fmt.Fprintln(stdout, string(raw))
	if data.Counts.Invalid > 0 {
		return exportExitError
	}
	return exportExitOK
}

func buildExportReproReport(data htmlexport.DashboardData, outPath string, htmlBytes []byte) (htmlexport.Report, error) {
	status := htmlexport.StatusOK
	if data.FleetStatus == htmlexport.FleetError || data.Counts.Invalid > 0 {
		if data.ReproductionSummary == nil || data.ReproductionSummary.Total == 0 {
			status = htmlexport.StatusError
		} else if data.FleetStatus == htmlexport.FleetError {
			status = htmlexport.StatusError
		} else {
			status = htmlexport.StatusAttention
		}
	} else if data.FleetStatus == htmlexport.FleetAttention {
		status = htmlexport.StatusAttention
	}
	res := map[string]any{
		"mode":                   "repro",
		"fleet_status":           data.FleetStatus,
		"total_inputs":           data.Counts.TotalInputs,
		"invalid_reports":        data.Counts.Invalid,
		"reproduction_summary":   data.ReproductionSummary,
		"reproductions":          data.Reproductions,
		"historical_comparisons": data.HistoricalComparisons,
	}
	if len(htmlBytes) > 0 && outPath != "" && outPath != "." {
		sum := sha256.Sum256(htmlBytes)
		res["output_path"] = outPath
		res["dashboard_bytes"] = len(htmlBytes)
		res["dashboard_sha256"] = hex.EncodeToString(sum[:])
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return htmlexport.Report{}, err
	}
	reproTotal := 0
	if data.ReproductionSummary != nil {
		reproTotal = data.ReproductionSummary.Total
	}
	summary := fmt.Sprintf("Evaluated %d Speculum reproduction(s) across %d historical target(s) (%d invalid, fleet=%s).",
		reproTotal, len(data.HistoricalComparisons), data.Counts.Invalid, data.FleetStatus)
	return htmlexport.Report{
		Schema:  htmlexport.SchemaVersion,
		Project: htmlexport.ProjectName,
		Status:  status,
		Summary: summary,
		Result:  json.RawMessage(raw),
	}, nil
}

// --- Shared input collection, output alias protection, and atomic writes ---

func gatherExportInputs(
	dirs []string,
	speculumDirs []string,
	capsules []string,
	files []string,
	useStdin bool,
	stdin io.Reader,
) ([]htmlexport.Input, []htmlexport.Input, bool, int, string) {
	hasSource := len(dirs) > 0 || len(speculumDirs) > 0 || len(capsules) > 0 || len(files) > 0 || useStdin
	inputs := make([]htmlexport.Input, 0, len(files)+1)
	specInputs := make([]htmlexport.Input, 0, len(capsules))

	for _, dir := range dirs {
		dirIn, err := htmlexport.ReadDirInputs(dir, htmlexport.DefaultMaxInputBytes)
		if err != nil {
			return nil, nil, hasSource, exportExitError, err.Error()
		}
		inputs = append(inputs, dirIn...)
	}
	for _, p := range files {
		inputs = append(inputs, htmlexport.ReadFileInput(p, htmlexport.DefaultMaxInputBytes))
	}
	if useStdin {
		if stdin == nil {
			return nil, nil, hasSource, exportExitError, "stdin reader is nil"
		}
		inputs = append(inputs, htmlexport.ReadLimited(stdin, "<stdin>", htmlexport.DefaultMaxInputBytes))
	}

	for _, c := range capsules {
		specInputs = append(specInputs, htmlexport.ReadSpeculumFileInput(c, htmlexport.DefaultMaxCapsuleBytes))
	}
	for _, sd := range speculumDirs {
		sdIn, err := htmlexport.ReadSpeculumDirInputs(sd, htmlexport.DefaultMaxCapsuleBytes)
		if err != nil {
			return nil, nil, hasSource, exportExitError, err.Error()
		}
		specInputs = append(specInputs, sdIn...)
	}

	return inputs, specInputs, hasSource, exportExitOK, ""
}

func readVerificationMaps(paths []string) ([]htmlexport.VerificationMap, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	out := make([]htmlexport.VerificationMap, 0, len(paths))
	for _, p := range paths {
		vm, err := htmlexport.ReadVerificationMapFile(p, htmlexport.DefaultMaxInputBytes)
		if err != nil {
			return nil, fmt.Errorf("read verification map %q: %w", p, err)
		}
		out = append(out, vm)
	}
	return out, nil
}

func validateExportOutputAliases(
	outPath, selfReportPath string,
	dirs, verFiles, capsules []string,
	inputs, specInputs []htmlexport.Input,
) error {
	if strings.TrimSpace(outPath) != "" {
		if err := ensureSafeExportOutputFile(outPath); err != nil {
			return err
		}
	}
	if strings.TrimSpace(selfReportPath) != "" {
		if err := ensureSafeExportOutputFile(selfReportPath); err != nil {
			return err
		}
	}

	var outRes, selfRes resolvedExportPath
	var err error
	if strings.TrimSpace(outPath) != "" {
		outRes, err = resolveExportNamedPath(outPath)
		if err != nil {
			return fmt.Errorf("resolve output path %q: %w", outPath, err)
		}
	}
	if strings.TrimSpace(selfReportPath) != "" {
		selfRes, err = resolveExportNamedPath(selfReportPath)
		if err != nil {
			return fmt.Errorf("resolve self-report path %q: %w", selfReportPath, err)
		}
	}
	if outRes.canon != "" && selfRes.canon != "" && exportPathsAlias(outRes, selfRes) {
		return fmt.Errorf("output path %q must not alias -self-report %q", outPath, selfReportPath)
	}

	checkProtected := func(kind, target string) error {
		if strings.TrimSpace(target) == "" || target == "<stdin>" {
			return nil
		}
		res, rErr := resolveExportNamedPath(target)
		if rErr != nil {
			return nil
		}
		if outRes.canon != "" && exportPathsAlias(outRes, res) {
			return fmt.Errorf("refusing to overwrite %s %q via -out", kind, target)
		}
		if selfRes.canon != "" && exportPathsAlias(selfRes, res) {
			return fmt.Errorf("refusing to overwrite %s %q via -self-report", kind, target)
		}
		return nil
	}

	for _, d := range dirs {
		if err := checkProtected("input directory", d); err != nil {
			return err
		}
	}
	for _, v := range verFiles {
		if err := checkProtected("verification map", v); err != nil {
			return err
		}
	}
	for _, c := range capsules {
		if err := checkProtected("capsule input", c); err != nil {
			return err
		}
	}
	for _, in := range inputs {
		if err := checkProtected("input report", in.Source); err != nil {
			return err
		}
	}
	for _, sin := range specInputs {
		if err := checkProtected("speculum input", sin.Source); err != nil {
			return err
		}
	}
	return nil
}

func ensureSafeExportOutputFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("inspect output target %q: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to overwrite symlink %q", path)
	}
	if info.IsDir() {
		return fmt.Errorf("output target %q is a directory", path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("refusing to write non-regular output target %q", path)
	}
	return nil
}

func writeExportJSONFile(path string, v any) error {
	if err := ensureSafeExportOutputFile(path); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".dag-ctl-export-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

type resolvedExportPath struct {
	canon  string
	info   os.FileInfo
	hasInf bool
}

func resolveExportNamedPath(p string) (resolvedExportPath, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return resolvedExportPath{}, err
	}
	canon := canonicalizeExportPath(abs)
	fi, sErr := os.Stat(abs)
	return resolvedExportPath{canon: canon, info: fi, hasInf: sErr == nil}, nil
}

// canonicalizeExportPath resolves symlinks along the deepest existing ancestor of abs
// so relative paths, symlinked ancestor dirs, and existing targets compare accurately.
func canonicalizeExportPath(abs string) string {
	clean := filepath.Clean(abs)
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(resolved)
	}
	var tail []string
	cur := clean
	for {
		parent := filepath.Dir(cur)
		base := filepath.Base(cur)
		if parent == cur {
			return clean
		}
		tail = append([]string{base}, tail...)
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{resolved}, tail...)
			return filepath.Clean(filepath.Join(parts...))
		}
	}
}

func exportPathsAlias(a, b resolvedExportPath) bool {
	if a.canon != "" && a.canon == b.canon {
		return true
	}
	if a.hasInf && b.hasInf && os.SameFile(a.info, b.info) {
		return true
	}
	if (runtime.GOOS == "darwin" || runtime.GOOS == "windows") && a.canon != "" && strings.EqualFold(a.canon, b.canon) {
		return true
	}
	return false
}
