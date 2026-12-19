package freeform

import "fmt"

// The learner predicts a graph. Wording is deliberately a separate, closed
// vocabulary of read-only deliverables. A subject is always current input.
func brief(goal, limits, role string, occurrence int, f features) (string, string) {
	action, check := contract(role, occurrence, f)
	if occurrence > 2 {
		action += fmt.Sprintf(" (additional independent case %d)", occurrence)
	}
	prefix := "Read only. " + action + " for “"
	subject := f.focus
	if subject == "" {
		subject = clean(goal)
	}
	if subject != clean(goal) {
		subject += " (original context “" + clean(goal) + "”)"
	}
	if l := excerpt(clean(limits), 90); l != "" {
		suffix := " Limits: " + l
		check = excerpt(check, 229-len(suffix)) + suffix
	}
	return prefix + excerpt(subject, 229-len(prefix)-len("”")) + "”", check
}
func contract(role string, n int, f features) (string, string) {
	fault := f.has("fault") || f.has("why") && !f.has("explain")
	numeric := f.has("numbers") || f.has("resources") || f.has("load")
	switch role {
	case "scope":
		if numeric {
			return "Set the units, time window and decision threshold", "Specify the population, baseline, required margin and missing inputs. State which assumptions could reverse the answer."
		}
		return "Separate the current question from background and settled decisions", "Identify the deliverable, audience and nonnegotiable limits. Name any missing fact that prevents a decision."
	case "survey":
		switch {
		case f.has("choice") && n <= 2:
			side := []string{"first", "other"}[n-1]
			return "Check the " + side + " option against the stated requirements", "Cite primary evidence for availability, exclusions and applicable terms. Mark each requirement satisfied, blocked or unknown."
		case n > 1:
			return "Find independent evidence and counterexamples", "Identify a distinct source, dates, coverage and the strongest contradiction. Flag shared sources."
		case fault:
			return "Reconstruct expected and observed behavior around the first divergence", "Cite the records, sequence of changes, last good example and first bad example. Flag gaps and affected cases."
		case f.has("design") || f.has("review"):
			return "Map the existing process and where its constraints apply", "Trace one complete example through the supplied material. Cite the interfaces, users, handoffs and gaps."
		default:
			return "Locate primary evidence for the requested claims", "Cite dated records and link each claim to the passage or observation that supports it. Identify missing sources."
		}
	case "measure":
		switch {
		case f.has("choice") && n <= 2:
			side := []string{"first", "alternative"}[n-1]
			return "Quantify the " + side + " option under matching conditions", "Show inputs and units, typical and adverse cases and the threshold at which this option fails. Label estimates."
		case n > 1:
			return "Quantify sensitivity to the least certain input", "Change one assumption at a time, show the resulting range and report the crossover point."
		case fault:
			return "Measure the difference between affected and unaffected cases", "Compare equivalent periods and populations. Report frequency, size, timing and the first change outside normal variation."
		case f.has("resources"):
			return "Calculate demand against available capacity over the full interval", "Itemize usage, frequency and losses in consistent units. Show the remaining margin under typical and worst credible conditions."
		default:
			return "Compute the requested quantity from source data", "Show the formula, inputs, units, denominator, time window and uncertainty. Separate observed values from estimates."
		}
	case "compare":
		if f.has("conflict") {
			return "Reconcile the conflicting accounts on common definitions", "Trace disagreements to specific records, assumptions or time periods. State what remains unresolved."
		}
		return "Rank viable alternatives under the stated constraints", "Use the same criteria for each option, cite decisive evidence and identify the assumption that would reverse the choice."
	case "diagnose":
		if n > 1 {
			return "Try to disprove the leading explanation", "Give a competing cause, distinguishing prediction and check against an unaffected case."
		}
		return "Isolate the earliest cause consistent with the symptoms", "Rank competing causes against the observed sequence. Give a discriminating check and its expected outcome for each."
	case "repair":
		return "Propose the smallest change that addresses the demonstrated cause", "Link each proposed edit to the failing case. Give a regression check, risks and a reversible fallback."
	case "design":
		if n > 1 {
			return "Design the exception path and recovery steps", "Cover the hardest constraint and partial failure. Name who acts, what is preserved and how to recover."
		}
		if f.has("write") {
			return "Draft the requested artifact in the audience's language", "Supply usable wording in the requested format, retain required details and remove unsupported claims."
		}
		return "Lay out a feasible design from inputs through handoff", "Name components, order, operating limits and dependencies. Walk a concrete example through the proposed design."
	case "validate":
		if n > 1 {
			return "Check the most consequential boundary and failure cases", "Give edge inputs, expected results, visible failure signals and a stop condition."
		}
		if fault {
			return "Check the suspected failure against a matched control", "Specify a minimal reproduction, expected result and independent check that would rule out recurrence or expose a regression."
		}
		if numeric {
			return "Test the proposed result against the limiting conditions", "Calculate the margin at the critical boundary, show an adverse case and state a falsifiable pass criterion."
		}
		return "Test each requirement against the proposed work", "Give concrete inputs, expected outcomes and failures, including a boundary case. Cite the evidence for each verdict."
	case "explain":
		return "Write the explanation for the intended reader", "Use one concrete example to connect the mechanism to the result. State the evidence and where the explanation stops."
	default:
		if f.has("write") {
			return "Produce the requested text using the supported findings", "Deliver the finished wording in the requested format. Preserve qualifications and separate unsupported details."
		}
		return "Resolve the original question using the preceding findings", "Give the answer, decisive evidence, unresolved uncertainty and the smallest next action that could change the decision."
	}
}
