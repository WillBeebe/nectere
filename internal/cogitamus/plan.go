package cogitamus

import (
	"errors"
	"fmt"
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
	if len(goal) > 4096 || !utf8.ValidString(goal) {
		return nil, errors.New("planner requires a UTF-8 goal of up to 4096 bytes")
	}
	goal = strings.TrimSpace(strings.Map(func(r rune) rune {
		if r != '\n' && unicode.IsControl(r) {
			return ' '
		}
		return r
	}, goal))
	if goal == "" {
		return nil, errors.New("planner requires a nonempty goal")
	}
	clauses := planDecoder().clauses(goal)
	var tasks []PlanTask
	var leaves []string
	emit := func(role planRole, subject string, deps []string) {
		spec := deliverables[role]
		name := fmt.Sprintf("cg_%02d_%s", len(tasks)+1, spec.name)
		prefix := "Read only. " + spec.brief + " for “"
		task := PlanTask{
			Name:       name,
			Purpose:    prefix + planExcerpt(subject, 229-len(prefix)-len("”")) + "”",
			Acceptance: spec.acceptance,
			DependsOn:  slices.Clone(deps),
		}
		tasks = append(tasks, task)
		leaves = slices.DeleteFunc(leaves, func(leaf string) bool { return slices.Contains(task.DependsOn, leaf) })
		leaves = append(leaves, name)
	}
	if len(clauses) == 1 {
		// Single requests have no explicit graph. Expand the predicted
		// objective into independent prerequisites and their consumer.
		role := clauses[0].role
		switch role {
		case design, diagnose:
			emit(survey, goal, nil)
			emit(validate, goal, nil)
		case repair:
			emit(diagnose, goal, nil)
			emit(validate, goal, nil)
		case compare:
			emit(survey, goal, nil)
			emit(scope, goal, nil)
		case measure, validate:
			emit(scope, goal, nil)
		case scope, survey:
			emit(role, goal, nil)
			role = synthesize
		default:
			emit(survey, goal, nil)
		}
		emit(role, goal, leaves)
		return tasks, nil
	}

	// Each explicit sequence starts a group. Independent branches within
	// that group inherit only the previous group's frontier.
	var frontier []string
	for i, c := range clauses {
		if c.link == sequential {
			frontier = slices.Clone(leaves)
		}
		deps := frontier
		if i > 0 && c.link == implicit {
			if c.role == synthesize {
				deps = leaves
			} else if planDecoder().follows(clauses[i-1].role, c.prediction) {
				deps = []string{tasks[i-1].Name}
			}
		}
		subject := c.subject
		// Ellipsis such as "design and test a sensor" leaves the first
		// verb without an object. Carry its surrounding goal as context.
		if c.imperative && len(strings.Fields(subject)) == 1 {
			subject = goal
		}
		emit(c.role, subject, deps)
	}
	if len(leaves) > 1 {
		emit(synthesize, goal, leaves)
	}
	return tasks, nil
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
	`[,.;]?\s+(?:(?:and\s+)?(?:then|in parallel|independently)|next|afterwards|finally|meanwhile|while|and|also)\s+|[;\n]+|[,.!?]\s+`)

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
		if len(clauses) > 0 && link == implicit && !pred.imperative {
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
		case "then", "and then", "next", "afterwards", "finally":
			link = sequential
		case "in parallel", "and in parallel", "meanwhile", "independently", "and independently", "while":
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
