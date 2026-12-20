package cogitamus

import (
	"errors"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// PlanTask is a proposed read-only assignment. Only the host can authorize
// and publish it. DependsOn names prior assignments whose outputs it needs.
type PlanTask struct {
	Name       string   `json:"name"`
	Purpose    string   `json:"purpose"`
	Acceptance string   `json:"acceptance"`
	DependsOn  []string `json:"depends_on"`
}

type planRole int

const (
	scope planRole = iota
	survey
	design
	diagnose
	repair
	measure
	validate
	compare
	explain
	synthesize
	roleCount
)

// Both the output vocabulary and the permissible work are constrained.
// Goal text can fill a subject slot but never becomes an ID, path or command.
var deliverables = [roleCount]struct{ name, brief, acceptance string }{
	scope:      {"scope", "Define success and constraints", "State the desired observable outcome, explicit constraints and unresolved assumptions."},
	survey:     {"survey", "Map relevant evidence and dependencies", "Cite sources or locations, identify dependencies and state what remains unknown."},
	design:     {"design", "Propose the smallest workable design", "Describe concrete changes, interfaces, tradeoffs and a verification method."},
	diagnose:   {"diagnose", "Trace potential causes and failure conditions", "Rank causes against evidence and give a discriminating check for each."},
	repair:     {"repair", "Propose a focused remedy", "Connect each change to the suspected cause, identify rollback criteria and specify a regression check."},
	measure:    {"measure", "Specify a reproducible measurement", "Give a baseline, metric, workload, units and decision threshold. Distinguish observations from estimates."},
	validate:   {"validate", "Derive independent acceptance checks", "List normal and adverse cases, inputs, expected outcomes and observable failures."},
	compare:    {"compare", "Compare alternatives against the criteria", "Give evidence for each tradeoff, rank options and explain what could change the choice."},
	explain:    {"explain", "Draft a clear explanation", "Provide an audience-appropriate draft, a concrete example and support for factual claims."},
	synthesize: {"synthesize", "Reconcile findings into a recommendation", "Use the available evidence, preserve disagreements and identify a concrete next step."},
}

// Plan decodes a Nexum-sized UTF-8 goal into a connected, topologically sorted
// graph of at most 12 evidence and design tasks. This specialist model learns
// English intents and implicit dependencies. Unknown phrases retain the
// original subject and receive a scoping task. It cannot infer arbitrary
// unstated constraints, authorize writes or replace a coordinator's review.
func Plan(goal string) ([]PlanTask, error) {
	return PlanWithConstraints(goal, "")
}

// PlanWithConstraints carries the explicit limits into both the decoder and
// the assignments. The host retains the complete goal and constraints.
func PlanWithConstraints(goal, constraints string) ([]PlanTask, error) {
	return planWithConstraints(goal, constraints, 0)
}

// PlanWithComputeBudget greedily expands parallel root branches toward
// targetParallelism (typically half of available compute slots, capped at
// Cogitamus's 12-task connected graph limit) so independent evidence tracks
// execute concurrently.
func PlanWithComputeBudget(goal, constraints string, targetParallelism int) ([]PlanTask, error) {
	return planWithConstraints(goal, constraints, targetParallelism)
}

func planWithConstraints(goal, constraints string, targetParallelism int) ([]PlanTask, error) {
	if !utf8.ValidString(constraints) {
		return nil, errors.New("planner requires UTF-8 constraints")
	}
	if len(goal) > 4096 || !utf8.ValidString(goal) {
		return nil, errors.New("planner requires a UTF-8 goal of up to 4096 bytes")
	}
	goal = plannerText(goal, true)
	if goal == "" {
		return nil, errors.New("planner requires a nonempty goal")
	}
	constraints = planExcerpt(plannerText(constraints, false), 90)
	clauses := planDecoder().clauses(goal)
	var tasks []PlanTask
	var leaves []string
	emit := func(spec assignment, subject string, deps []string) {
		task := bindAssignment(spec, subject, constraints, deps, len(tasks)+1)
		tasks = append(tasks, task)
		leaves = slices.DeleteFunc(leaves, func(leaf string) bool { return slices.Contains(task.DependsOn, leaf) })
		leaves = append(leaves, task.Name)
	}
	first := clauses[0]
	// Decode one objective with its requested conclusion. Explicitly ordered
	// follow-ups remain separate even when they ask for a recommendation.
	if len(clauses) == 1 || (len(clauses) == 2 && clauses[1].link == implicit &&
		((investigation.MatchString(first.subject) && conclusion.MatchString(clauses[1].subject)) ||
			(!first.imperative && !strings.Contains(first.subject, ";")))) {
		c := interpret(goal, first.role)
		tokens := c.actions(constraints)
		for i, tok := range tokens {
			emit(actionFor(tok[1:]), c.subject(tok[1:]), graphDeps(tok, tasks, leaves, i == len(tokens)-1))
		}
		if targetParallelism > 1 && !slices.Contains(c.markers, "@missing") {
			tasks = expandParallelRoots(tasks, c.topic, constraints, targetParallelism)
		}
		return tasks, nil
	}

	// Each explicit sequence starts a group. Independent branches within
	// that group inherit only the previous group's frontier.
	var frontier []string
	for i, c := range clauses {
		if c.link == sequential {
			frontier = slices.Clone(leaves)
		}
		// An explicit worker count can also prefix a longer workflow.
		// Reserve space for all later instructions and a possible join.
		if i == 0 {
			ctx := interpret(c.subject, c.role)
			if ctx.team > 0 && slices.Contains(ctx.markers, "@team") {
				ctx.team = min(ctx.team, 12-len(clauses))
				ops := ctx.actions(constraints)
				for _, op := range ops[:len(ops)-1] {
					emit(actionFor(op[1:]), ctx.topic, nil)
				}
				continue
			}
		}
		deps := frontier
		if i > 0 && c.link == implicit {
			if c.role == synthesize || (len(leaves) > 1 && (c.role == compare || collective.MatchString(c.subject))) {
				deps = leaves
			} else if planDecoder().follows(clauses[i-1].role, c.prediction) {
				deps = []string{tasks[len(tasks)-1].Name}
			}
		}
		subject := c.subject
		// Ellipsis such as "design and test a sensor" leaves the first
		// verb without an object. Carry its surrounding goal as context.
		if c.imperative && len(strings.Fields(subject)) == 1 {
			subject = goal
		}
		emit(actionFor(deliverables[c.role].name), subject, deps)
	}
	if len(leaves) > 1 {
		emit(actionFor("synthesize"), goal, leaves)
	}
	if targetParallelism > 1 {
		tasks = expandParallelRoots(tasks, goal, constraints, targetParallelism)
	}
	return tasks, nil
}

// expandParallelRoots adds distinct orthogonal root-level read-only evidence
// tracks up to targetParallelism (capped at 12 total tasks) and wires them
// into the terminal node so the DAG stays connected while maximizing wave-0
// concurrency.
func expandParallelRoots(base []PlanTask, subject, constraints string, targetParallelism int) []PlanTask {
	const maxPlanTasks = 12
	if len(base) < 2 || len(base) >= maxPlanTasks || targetParallelism <= 1 {
		return base
	}
	rootCount := 0
	usedBriefs := make(map[string]bool, len(base))
	for _, t := range base {
		if len(t.DependsOn) == 0 {
			rootCount++
		}
		usedBriefs[t.Purpose] = true
	}
	desiredRoots := min(targetParallelism, maxPlanTasks-1)
	if rootCount >= desiredRoots {
		return base
	}
	budget := min(desiredRoots-rootCount, maxPlanTasks-len(base))
	if budget <= 0 {
		return base
	}
	candidates := []string{"sources", "options", "check", "cost", "limits", "impact", "data", "interfaces", "alternative", "needs", "compat"}
	var extra []PlanTask
	for _, key := range candidates {
		if len(extra) >= budget {
			break
		}
		spec := actionFor(key)
		cand := bindAssignment(spec, subject, constraints, nil, len(base)+len(extra)+1)
		if usedBriefs[cand.Purpose] {
			continue
		}
		usedBriefs[cand.Purpose] = true
		extra = append(extra, cand)
	}
	if len(extra) == 0 {
		return base
	}
	// Insert extra parallel roots before the terminal task and rewire the
	// terminal task to join all new roots alongside its original dependencies.
	prefix := base[:len(base)-1]
	terminal := base[len(base)-1]
	combined := make([]PlanTask, 0, len(base)+len(extra))
	rename := make(map[string]string, len(base))
	for _, t := range prefix {
		idx := len(combined) + 1
		role := t.Name[6:]
		newName := taskName(idx, role)
		rename[t.Name] = newName
		t.Name = newName
		t.DependsOn = remapDeps(t.DependsOn, rename)
		combined = append(combined, t)
	}
	extraNames := make([]string, 0, len(extra))
	for _, t := range extra {
		idx := len(combined) + 1
		role := t.Name[6:]
		t.Name = taskName(idx, role)
		t.DependsOn = nil
		extraNames = append(extraNames, t.Name)
		combined = append(combined, t)
	}
	termIdx := len(combined) + 1
	terminal.Name = taskName(termIdx, terminal.Name[6:])
	terminal.DependsOn = append(remapDeps(terminal.DependsOn, rename), extraNames...)
	combined = append(combined, terminal)
	return combined
}

func remapDeps(deps []string, rename map[string]string) []string {
	if len(deps) == 0 {
		return nil
	}
	out := make([]string, len(deps))
	for i, d := range deps {
		if next, ok := rename[d]; ok {
			out[i] = next
		} else {
			out[i] = d
		}
	}
	return out
}

func plannerText(text string, keepLines bool) string {
	return strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && !(keepLines && r == '\n') {
			return ' '
		}
		return r
	}, text))
}

func bindAssignment(spec assignment, subject, constraints string, deps []string, index int) PlanTask {
	role := spec.role
	name := taskName(index, deliverables[role].name)
	prefix := "Read only. " + spec.brief + " for “"
	if constraints != "" {
		spec.acceptance = planExcerpt(spec.acceptance, 229-len(" Limits: ")-len(constraints)) + " Limits: " + constraints
	}
	return PlanTask{
		Name:       name,
		Purpose:    prefix + planExcerpt(subject, 229-len(prefix)-len("”")) + "”",
		Acceptance: spec.acceptance,
		DependsOn:  slices.Clone(deps),
	}
}

func planExcerpt(subject string, budget int) string {
	s := strings.Join(strings.Fields(subject), " ")
	if len(s) <= budget {
		return s
	}
	i := budget - len("…")
	for !utf8.RuneStart(s[i]) {
		i--
	}
	return strings.TrimSpace(s[:i]) + "…"
}

var (
	investigation = regexp.MustCompile(`(?i)\b(research|explore|investigate|study|why)\b`)
	conclusion    = regexp.MustCompile(`(?i)\b(recommend|choose|select|fix|remedy|mitigate)\b`)
	nounPhrase    = regexp.MustCompile(`(?i)^(?:daylight saving|load balancing|power consumption|error handling|test coverage|service availability|build times|time zones|design patterns|change management|release notes|time limits?)\b`)
	collective    = regexp.MustCompile(`(?i)\b(both|together|combined|findings|results|them|their|those|these)\b`)
)

type relation int

const (
	implicit relation = iota
	sequential
	parallel
)

type clause struct {
	subject string
	link    relation
	prediction
}

// Connectors offer boundaries to the decoder. Preserve "compare A and B",
// filenames, decimals and quoted fragments. Limit decoding to 11 clauses
// plus one possible join. The signed goal retains all text.
var connector = regexp.MustCompile(`(?i)"[^"]*"|“[^”]*”|\x60[^\x60]*\x60|` +
	`[,.;]?\s+(?:(?:and\s+)?(?:then|in parallel with|in parallel|independently)|next|afterwards|finally|meanwhile|while|and|also|followed by|after that|subsequently|in parallel with|separately|simultaneously)\s+|[;\n]+|[,.!?]\s+`)

func (n *planNetwork) clauses(goal string) []clause {
	var clauses []clause
	start, priorStart := 0, 0
	link := implicit
	appendSpan := func(end int) {
		text := strings.TrimSpace(goal[start:end])
		if text == "" {
			return
		}
		pred := n.predictRole(text)
		if len(clauses) > 0 && link == implicit && (!pred.imperative || nounPhrase.MatchString(text)) {
			clauses[len(clauses)-1].subject = strings.TrimSpace(goal[priorStart:end])
			return
		}
		priorStart = start
		clauses = append(clauses, clause{text, link, pred})
	}
	for _, pos := range connector.FindAllStringIndex(goal, -1) {
		token := goal[pos[0]:pos[1]]
		if strings.HasPrefix(token, "“") || token[0] == '"' || token[0] == '`' {
			continue
		}
		sep := strings.Trim(strings.ToLower(token), " \t\n,.;!?")
		sep = strings.Join(strings.Fields(sep), " ")
		appendSpan(pos[0])
		start = pos[1]
		switch sep {
		case "then", "and then", "next", "afterwards", "finally", "followed by", "after that", "subsequently":
			link = sequential
		case "in parallel", "and in parallel", "meanwhile", "independently", "and independently", "while", "separately", "in parallel with", "simultaneously":
			link = parallel
		default:
			link = implicit
		}
		if len(clauses) >= 10 {
			break
		}
	}
	appendSpan(len(goal))
	if len(clauses) == 0 {
		clauses = append(clauses, clause{subject: goal})
	}
	return clauses
}
