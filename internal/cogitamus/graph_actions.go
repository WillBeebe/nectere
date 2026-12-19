package cogitamus

// Action tokens bind an intent to an evidence contract. The vocabulary is
// closed. Only quoted subjects come from the request.
type assignment struct {
	role              planRole
	brief, acceptance string
}

var graphActions = map[string]assignment{
	// Additional contracts for repeated coordinator corrections.
	"field":       {measure, "Quantify observed performance in the field", "Cite field records, sites, dates, units and operating conditions. Report variability, missing data and limits on generalization."},
	"load":        {measure, "Compare observed performance under matched loads", "Under equal resource limits, compare throughput, tail latency and errors across typical and peak workloads. Report variance and missing measurements."},
	"incident":    {diagnose, "Reconstruct reported incidents from trace evidence", "Link incident records to the sequence of events, affected users and violated guarantees. Separate demonstrated causes from hypotheses."},
	"energy":      {validate, "Check energy use against the available power budget", "Compare worst-case and typical consumption over the required duration with usable capacity. Cite power figures, duty cycles, margins and unknowns."},
	"rollback":    {validate, "Test whether the proposed rollback restores the original behavior", "Identify the last reversible step, data at risk, restoration criteria and an observable recovery check."},
	"replicate":   {validate, "Verify that a second observer could reproduce the result", "Specify independent inputs, controls, comparison tolerances and a failure criterion. State which evidence is shared."},
	"missing":     {scope, "Identify the missing research question", "Check the supplied context for a subject, intended decision and audience. Keep researchers idle until the subject is known."},
	"clarify":     {synthesize, "Ask for the research topic before assigning workers", "Return a single clarification asking what to investigate and which decision the research should inform."},
	"needs":       {scope, "Define the decision and operating conditions", "Identify who will use the result, the required outcome, hard limits and assumptions that could reverse the decision."},
	"data":        {measure, "Find representative measurements and baselines", "Cite records, units, date ranges and missing observations. Separate measured quantities from estimates."},
	"sources":     {survey, "Locate primary studies and original records", "Cite primary sources, publication dates, methods and the claims each actually supports."},
	"options":     {survey, "Inventory viable approaches and precedents", "Describe credible alternatives, where each has been used and which requirements it can meet."},
	"interfaces":  {survey, "Map integration and operating requirements", "Identify dependencies, compatibility constraints and operational changes each approach requires."},
	"limits":      {survey, "Investigate adverse conditions and failure modes", "Document limiting conditions, likely failure mechanisms and evidence for practical mitigations."},
	"cost":        {measure, "Compare lifecycle costs and resource needs", "Use comparable units, include setup and operating costs, give ranges and identify the assumption with greatest leverage."},
	"impact":      {survey, "Assess downstream effects and affected groups", "Identify who bears each cost or risk, indirect effects and any evidence gaps."},
	"check":       {validate, "Check claims against independent evidence", "Trace claims to their original evidence, flag shared sources and contradictions, and identify a falsifying observation."},
	"alternative": {compare, "Evaluate the strongest competing explanation or alternative", "Compare against the status quo under the same assumptions and name conditions that would change the ranking."},
	"brief":       {synthesize, "Reconcile evidence into a decision brief", "Give a conditional recommendation, cite supporting findings, preserve dissent and name the most useful next check."},
	"workload":    {scope, "Define a common workload and decision criteria", "Specify representative operations, scale, resource limits, user impact and measurable success thresholds."},
	"left":        {survey, "Assess the first candidate against the workload", "Document its architecture, operating costs, limits and evidence for each criterion under the agreed workload."},
	"right":       {survey, "Assess the second candidate against the workload", "Document required supporting components, operating costs, limits and evidence for each criterion under the same workload."},
	"tradeoffs":   {compare, "Rank viable options against common criteria", "Build an evidence-backed comparison, rule out infeasible choices and show how the ranking changes under uncertain assumptions."},
	"contract":    {survey, "Map existing behavior, clients and contracts", "Trace entry points, interfaces and invariants to source locations. Identify externally observable behavior that must survive."},
	"compat":      {survey, "Check client and deployment compatibility", "Identify version skew, unsupported consumers and infrastructure limits on running both versions together."},
	"mapping":     {design, "Design the transition between old and new contracts", "Map operations, data, errors and edge cases. Identify incompatible semantics and required translations."},
	"coexist":     {design, "Plan reversible coexistence and staged adoption", "Define how old and new paths operate together, how clients switch, and what restores the previous state."},
	"gates":       {validate, "Define readiness checks and rollback thresholds", "Specify comparison inputs, failure cases, acceptance thresholds and the observation that should stop rollout."},
	"runbook":     {synthesize, "Write a staged plan with decision points", "Order the phases, prerequisites, go or stop criteria and fallback for each phase. Leave all changes for approval."},
	"timeline":    {scope, "Align the incident timeline with a healthy baseline", "Identify onset, affected cohorts, last known good state and the historical observations needed to isolate the change."},
	"change":      {survey, "Trace recent changes along the affected path", "Cite relevant code, configuration, deployment and dependency changes and their timing relative to first symptoms."},
	"traces":      {measure, "Localize the symptom in existing traces and metrics", "Compare affected and healthy cohorts at each stage, quantify the difference and report gaps in instrumentation."},
	"confounders": {validate, "Test competing explanations against historical evidence", "Check demand, saturation, upstream failures and measurement changes. Give evidence for and against each."},
	"cause":       {diagnose, "Rank causes by fit to timing and observed symptoms", "Explain the mechanism, cite supporting and conflicting evidence and propose the smallest discriminating check."},
	"flow":        {scope, "Trace one operation across state changes and handoffs", "Locate entry, validation, persistence, external effects and acknowledgement. Mark boundaries where progress can be lost."},
	"normal":      {survey, "Review normal and invalid inputs against the contract", "Trace expected outputs and state updates to code locations. Identify unchecked assumptions and invalid transitions."},
	"fault":       {diagnose, "Analyze partial failure and concurrent execution", "Construct a failure sequence, identify the affected invariant and locate missing safeguards against duplicate or lost effects."},
	"retry":       {diagnose, "Trace retries, timeouts and ambiguous outcomes", "Distinguish transient and permanent failures and show what happens when a successful operation is repeated."},
	"coverage":    {validate, "Check counterexamples against tests and guarantees", "Match each suspected failure to existing coverage and explicit guarantees. State minimal uncovered regression cases."},
	"review":      {synthesize, "Produce a severity-ordered review", "Cite locations, impact, confidence, reproduction conditions and a proposed remedy for each confirmed finding."},
	"trace":       {survey, "Trace a representative example from input to result", "Find the entry point, follow key decisions through completion and cite the source of each transition."},
	"baseline":    {measure, "Establish a reproducible measurement baseline", "Define representative inputs, units, environment, repetitions, variability and the current comparison point."},
	"variants":    {design, "Design controlled workload variations", "Vary one factor at a time, specify controls and predict which bottleneck each comparison can isolate."},
}

func actionFor(key string) assignment {
	if a, ok := graphActions[key]; ok {
		return a
	}
	for i, spec := range deliverables {
		if spec.name == key {
			return assignment{planRole(i), spec.brief, spec.acceptance}
		}
	}
	panic("unknown embedded graph action: " + key)
}
