// Package schema parses, composes (`uses:` sub-DAGs), validates, and renders
// declarative YAML/JSON DAG specifications for Nectere (Antigravity plugin,
// Nexum v2.4.0).
package schema

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	SessionModeNew      = "new_session"
	SessionModeContinue = "continue_session"
	SessionModeFork     = "fork_session"

	OutcomeAccepted   = "accepted"
	OutcomeIncomplete = "incomplete"
	OutcomeRejected   = "rejected"
	OutcomeAny        = "any"

	PermissionPolicyYOLO            = "yolo"
	PermissionPolicyBoundedResearch = "bounded_research"
	PermissionPolicyStrict          = "strict"

	OnFailureFailFast = "fail_fast"
	OnFailureContinue = "continue"

	BudgetPolicyIncomplete = "incomplete"
	BudgetPolicyFail       = "fail"
	BudgetPolicyAccept     = "accept"

	DefaultCoordinatorAgent = "dag-coordinator"
	DefaultCoordinatorModel = "Gemini 4 Hydrogen (High)"

	SwarmModeNative = "native"
	SwarmModeNexum  = "nexum"
)

var (
	validIDRe       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	templateTokenRe = regexp.MustCompile(`\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}`)
)

// Pipeline is the top-level declarative DAG specification.
type Pipeline struct {
	Version     int                  `yaml:"version" json:"version"`
	Name        string               `yaml:"name" json:"name"`
	Description string               `yaml:"description,omitempty" json:"description,omitempty"`
	Inputs      map[string]InputSpec `yaml:"inputs,omitempty" json:"inputs,omitempty"`
	Coordinator CoordinatorSpec      `yaml:"coordinator,omitempty" json:"coordinator,omitempty"`
	Defaults    NodeDefaults         `yaml:"defaults,omitempty" json:"defaults,omitempty"`
	Notify      NotifySpec           `yaml:"notify,omitempty" json:"notify,omitempty"`
	Gates       []GateSpec           `yaml:"gates,omitempty" json:"gates,omitempty"`
	Nodes       []NodeSpec           `yaml:"nodes" json:"nodes"`

	// SourcePath is populated when loaded from disk (not serialized).
	SourcePath string `yaml:"-" json:"source_path,omitempty"`
}

// InputSpec describes a typed pipeline parameter.
type InputSpec struct {
	Type        string `yaml:"type,omitempty" json:"type,omitempty"`
	Required    bool   `yaml:"required,omitempty" json:"required,omitempty"`
	Default     string `yaml:"default,omitempty" json:"default,omitempty"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
}

// CoordinatorSpec configures the autonomous Zero-HITL top-level supervisor.
type CoordinatorSpec struct {
	Enabled            *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Agent              string `yaml:"agent,omitempty" json:"agent,omitempty"`
	Model              string `yaml:"model,omitempty" json:"model,omitempty"`
	MaxTurnsPerNode    int    `yaml:"max_turns_per_node,omitempty" json:"max_turns_per_node,omitempty"`
	MaxQuestionAnswers int    `yaml:"max_question_answers,omitempty" json:"max_question_answers,omitempty"`
	PermissionPolicy   string `yaml:"permission_policy,omitempty" json:"permission_policy,omitempty"`
	OnBudgetExhausted  string `yaml:"on_budget_exhausted,omitempty" json:"on_budget_exhausted,omitempty"`
}

// IsEnabled returns whether the autonomous Coordinator is enabled (default true).
func (c CoordinatorSpec) IsEnabled() bool {
	if c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// NodeDefaults holds pipeline-wide execution defaults.
type NodeDefaults struct {
	TimeoutSeconds int    `yaml:"timeout_seconds,omitempty" json:"timeout_seconds,omitempty"`
	OnFailure      string `yaml:"on_failure,omitempty" json:"on_failure,omitempty"`
	MaxRetries     int    `yaml:"max_retries,omitempty" json:"max_retries,omitempty"`
	MaxConcurrency int    `yaml:"max_concurrency,omitempty" json:"max_concurrency,omitempty"`
}

// NotifySpec configures optional opt-in terminal notifications (e.g. Comlink handset).
type NotifySpec struct {
	ComlinkContact string `yaml:"comlink_contact,omitempty" json:"comlink_contact,omitempty"`
	OnComplete     bool   `yaml:"on_complete,omitempty" json:"on_complete,omitempty"`
	OnFailure      bool   `yaml:"on_failure,omitempty" json:"on_failure,omitempty"`
}

// GateSpec defines an optional Nexum AccordGate aggregating multiple reviewer nodes.
type GateSpec struct {
	ID        string            `yaml:"id" json:"id"`
	Purpose   string            `yaml:"purpose,omitempty" json:"purpose,omitempty"`
	Voters    []string          `yaml:"voters" json:"voters"`
	Options   []string          `yaml:"options" json:"options"`
	Weights   map[string]uint64 `yaml:"weights,omitempty" json:"weights,omitempty"`
	AllowVeto bool              `yaml:"allow_veto,omitempty" json:"allow_veto,omitempty"`
	Quorum    uint64            `yaml:"quorum,omitempty" json:"quorum,omitempty"`
}

// DependencySpec binds a node to an upstream node and required Nexum TaskOutcome.
type DependencySpec struct {
	Node    string `yaml:"node" json:"node"`
	Outcome string `yaml:"outcome,omitempty" json:"outcome,omitempty"`
}

// DependencyList supports both scalar YAML strings ("swarm_research") and
// structured maps ({node: "swarm_research", outcome: "incomplete"}).
type DependencyList []DependencySpec

// UnmarshalYAML decodes either a list of strings or a list of DependencySpec maps.
func (d *DependencyList) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.SequenceNode {
		return fmt.Errorf("depends_on must be a sequence, got kind %v", value.Kind)
	}
	out := make([]DependencySpec, 0, len(value.Content))
	for _, item := range value.Content {
		switch item.Kind {
		case yaml.ScalarNode:
			var id string
			if err := item.Decode(&id); err != nil {
				return err
			}
			out = append(out, DependencySpec{Node: strings.TrimSpace(id), Outcome: OutcomeAccepted})
		case yaml.MappingNode:
			var dep DependencySpec
			if err := item.Decode(&dep); err != nil {
				return err
			}
			dep.Node = strings.TrimSpace(dep.Node)
			if dep.Outcome == "" {
				dep.Outcome = OutcomeAccepted
			}
			out = append(out, dep)
		default:
			return fmt.Errorf("depends_on item must be a node ID string or {node, outcome} mapping")
		}
	}
	*d = out
	return nil
}

// GateDependencySpec binds a node to a terminal Nexum AccordGate resolution.
type GateDependencySpec struct {
	Gate          string `yaml:"gate" json:"gate"`
	RequiredPhase string `yaml:"required_phase,omitempty" json:"required_phase,omitempty"`
	Option        string `yaml:"option,omitempty" json:"option,omitempty"`
}

// NodeSpec defines one executable DAG node or a composable `uses:` sub-DAG reference.
type NodeSpec struct {
	ID                 string               `yaml:"id" json:"id"`
	Name               string               `yaml:"name,omitempty" json:"name,omitempty"`
	DependsOn          DependencyList       `yaml:"depends_on,omitempty" json:"depends_on,omitempty"`
	GateDependencies   []GateDependencySpec `yaml:"gate_dependencies,omitempty" json:"gate_dependencies,omitempty"`
	Agent              string               `yaml:"agent,omitempty" json:"agent,omitempty"`
	Model              string               `yaml:"model,omitempty" json:"model,omitempty"`
	SessionMode        string               `yaml:"session_mode,omitempty" json:"session_mode,omitempty"`
	SessionFrom        string               `yaml:"session_from,omitempty" json:"session_from,omitempty"`
	Swarm              bool                 `yaml:"swarm,omitempty" json:"swarm,omitempty"`
	SwarmMode          string               `yaml:"swarm_mode,omitempty" json:"swarm_mode,omitempty"`
	Goal               string               `yaml:"goal,omitempty" json:"goal,omitempty"`
	AcceptanceCriteria string               `yaml:"acceptance_criteria,omitempty" json:"acceptance_criteria,omitempty"`
	SkipGoalGate       bool                 `yaml:"skip_goal_gate,omitempty" json:"skip_goal_gate,omitempty"`
	Prompt             string               `yaml:"prompt,omitempty" json:"prompt,omitempty"`
	PermissionPolicy   string               `yaml:"permission_policy,omitempty" json:"permission_policy,omitempty"`
	TimeoutSeconds     int                  `yaml:"timeout_seconds,omitempty" json:"timeout_seconds,omitempty"`
	MaxRetries         int                  `yaml:"max_retries,omitempty" json:"max_retries,omitempty"`
	OnFailure          string               `yaml:"on_failure,omitempty" json:"on_failure,omitempty"`
	Condition          string               `yaml:"condition,omitempty" json:"condition,omitempty"`

	// Sub-DAG composition (`uses: ./components/audit_and_synthesize.yaml`).
	Uses string            `yaml:"uses,omitempty" json:"uses,omitempty"`
	With map[string]string `yaml:"with,omitempty" json:"with,omitempty"`
}

// ValidatedPlan is a fully expanded, normalized, topologically sorted DAG.
type ValidatedPlan struct {
	Pipeline  Pipeline
	NodesByID map[string]NodeSpec
	GatesByID map[string]GateSpec
	TopoOrder []string
	Layers    [][]string // Topological layers for UI graph layout
	Ancestors map[string]map[string]bool
	Warnings  []string
}

// LoadFile reads, expands (`uses:` sub-DAGs), normalizes, and validates a YAML or JSON pipeline file.
func LoadFile(path string) (*ValidatedPlan, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve pipeline path %q: %w", path, err)
	}
	raw, err := os.ReadFile(abs)
	if err != nil {
		return nil, fmt.Errorf("read pipeline %q: %w", abs, err)
	}
	return ParseAndValidate(raw, abs)
}

// ParseAndValidate parses YAML/JSON bytes, resolves `uses:` sub-DAGs relative to sourcePath,
// applies defaults, and enforces all structural, topological, and session invariants.
func ParseAndValidate(raw []byte, sourcePath string) (*ValidatedPlan, error) {
	var p Pipeline
	if err := yaml.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("parse pipeline YAML/JSON: %w", err)
	}
	p.SourcePath = sourcePath
	stack := []string{}
	if sourcePath != "" {
		stack = append(stack, filepath.Clean(sourcePath))
	}
	expanded, err := expandSubDAGs(p, filepath.Dir(sourcePath), stack)
	if err != nil {
		return nil, err
	}
	applyDefaults(&expanded)
	return Validate(expanded)
}

func expandSubDAGs(p Pipeline, baseDir string, includeStack []string) (Pipeline, error) {
	hasUses := false
	for _, n := range p.Nodes {
		if strings.TrimSpace(n.Uses) != "" {
			hasUses = true
			break
		}
	}
	if !hasUses {
		return p, nil
	}

	aliasSink := make(map[string]string) // parent sub-DAG node ID -> terminal sink node ID
	var expandedNodes []NodeSpec
	expandedGates := slices.Clone(p.Gates)

	for _, n := range p.Nodes {
		if strings.TrimSpace(n.Uses) == "" {
			expandedNodes = append(expandedNodes, n)
			continue
		}
		if !validIDRe.MatchString(n.ID) {
			return Pipeline{}, fmt.Errorf("invalid sub-DAG node id %q", n.ID)
		}
		refPath := n.Uses
		if !filepath.IsAbs(refPath) {
			if baseDir == "" {
				return Pipeline{}, fmt.Errorf("node %q uses relative path %q without a base directory", n.ID, refPath)
			}
			refPath = filepath.Join(baseDir, refPath)
		}
		cleanRef := filepath.Clean(refPath)
		if slices.Contains(includeStack, cleanRef) {
			return Pipeline{}, fmt.Errorf("circular sub-DAG include detected: %s -> %s", strings.Join(includeStack, " -> "), cleanRef)
		}
		childBytes, err := os.ReadFile(cleanRef)
		if err != nil {
			return Pipeline{}, fmt.Errorf("node %q load sub-DAG %q: %w", n.ID, cleanRef, err)
		}
		var child Pipeline
		if err := yaml.Unmarshal(childBytes, &child); err != nil {
			return Pipeline{}, fmt.Errorf("node %q parse sub-DAG %q: %w", n.ID, cleanRef, err)
		}
		child, err = expandSubDAGs(child, filepath.Dir(cleanRef), append(slices.Clone(includeStack), cleanRef))
		if err != nil {
			return Pipeline{}, err
		}
		if len(child.Nodes) == 0 {
			return Pipeline{}, fmt.Errorf("sub-DAG %q referenced by node %q has no nodes", cleanRef, n.ID)
		}

		// Map child input bindings (`with:`).
		childInputBindings := make(map[string]string, len(child.Inputs))
		for k, spec := range child.Inputs {
			if val, ok := n.With[k]; ok {
				childInputBindings[k] = val
			} else if spec.Default != "" {
				childInputBindings[k] = spec.Default
			} else if spec.Required {
				return Pipeline{}, fmt.Errorf("node %q sub-DAG %q missing required input %q in 'with:'", n.ID, n.Uses, k)
			}
		}
		for k, val := range n.With {
			childInputBindings[k] = val
		}

		prefix := n.ID + "__"
		childIDMap := make(map[string]string, len(child.Nodes))
		childGateMap := make(map[string]string, len(child.Gates))
		hasOutgoing := make(map[string]bool, len(child.Nodes))
		for _, cn := range child.Nodes {
			childIDMap[cn.ID] = prefix + cn.ID
			for _, dep := range cn.DependsOn {
				hasOutgoing[dep.Node] = true
			}
		}
		for _, cg := range child.Gates {
			newGID := prefix + cg.ID
			childGateMap[cg.ID] = newGID
			ng := cg
			ng.ID = newGID
			ng.Voters = make([]string, len(cg.Voters))
			for i, v := range cg.Voters {
				if mapped, ok := childIDMap[v]; ok {
					ng.Voters[i] = mapped
				} else {
					ng.Voters[i] = v
				}
			}
			if len(cg.Weights) > 0 {
				ng.Weights = make(map[string]uint64, len(cg.Weights))
				for k, w := range cg.Weights {
					if mapped, ok := childIDMap[k]; ok {
						ng.Weights[mapped] = w
					} else {
						ng.Weights[k] = w
					}
				}
			}
			expandedGates = append(expandedGates, ng)
		}

		var sinks []string
		for _, cn := range child.Nodes {
			if !hasOutgoing[cn.ID] {
				sinks = append(sinks, childIDMap[cn.ID])
			}
		}
		if len(sinks) == 0 {
			sinks = append(sinks, childIDMap[child.Nodes[len(child.Nodes)-1].ID])
		}
		aliasSink[n.ID] = sinks[len(sinks)-1]

		for _, cn := range child.Nodes {
			nn := cn
			nn.ID = childIDMap[cn.ID]
			if nn.Name == "" {
				nn.Name = cn.ID
			}
			if n.Name != "" {
				nn.Name = n.Name + " / " + nn.Name
			}

			// Rewrite dependencies: entry nodes inherit outer depends_on + gate_dependencies.
			if len(cn.DependsOn) == 0 {
				nn.DependsOn = slices.Clone(n.DependsOn)
				nn.GateDependencies = append(slices.Clone(n.GateDependencies), nn.GateDependencies...)
			} else {
				remapped := make(DependencyList, len(cn.DependsOn))
				for i, dep := range cn.DependsOn {
					if mapped, ok := childIDMap[dep.Node]; ok {
						dep.Node = mapped
					}
					remapped[i] = dep
				}
				nn.DependsOn = remapped
			}
			for i, gd := range nn.GateDependencies {
				if mapped, ok := childGateMap[gd.Gate]; ok {
					gd.Gate = mapped
				}
				nn.GateDependencies[i] = gd
			}
			if nn.SessionFrom != "" {
				if mapped, ok := childIDMap[nn.SessionFrom]; ok {
					nn.SessionFrom = mapped
				}
			}

			// Rewrite prompt/goal/acceptance templates inside child node.
			rewriteChildText := func(s string) string {
				return templateTokenRe.ReplaceAllStringFunc(s, func(match string) string {
					sub := templateTokenRe.FindStringSubmatch(match)
					if len(sub) < 2 {
						return match
					}
					expr := sub[1]
					if strings.HasPrefix(expr, "inputs.") {
						key := strings.TrimPrefix(expr, "inputs.")
						if bound, ok := childInputBindings[key]; ok {
							return bound
						}
					}
					if strings.HasPrefix(expr, "nodes.") {
						parts := strings.SplitN(expr, ".", 3)
						if len(parts) == 3 {
							if mapped, ok := childIDMap[parts[1]]; ok {
								return fmt.Sprintf("{{nodes.%s.%s}}", mapped, parts[2])
							}
						}
					}
					return match
				})
			}
			nn.Prompt = rewriteChildText(nn.Prompt)
			nn.Goal = rewriteChildText(nn.Goal)
			nn.AcceptanceCriteria = rewriteChildText(nn.AcceptanceCriteria)
			nn.Condition = rewriteChildText(nn.Condition)

			expandedNodes = append(expandedNodes, nn)
		}
	}

	// Rewrite references in remaining outer nodes/gates pointing to a sub-DAG node ID.
	if len(aliasSink) > 0 {
		for i := range expandedNodes {
			n := &expandedNodes[i]
			for j, dep := range n.DependsOn {
				if sink, ok := aliasSink[dep.Node]; ok {
					n.DependsOn[j].Node = sink
				}
			}
			if sink, ok := aliasSink[n.SessionFrom]; ok {
				n.SessionFrom = sink
			}
			rewriteAlias := func(s string) string {
				return templateTokenRe.ReplaceAllStringFunc(s, func(match string) string {
					sub := templateTokenRe.FindStringSubmatch(match)
					if len(sub) < 2 {
						return match
					}
					expr := sub[1]
					if strings.HasPrefix(expr, "nodes.") {
						parts := strings.SplitN(expr, ".", 3)
						if len(parts) == 3 {
							if sink, ok := aliasSink[parts[1]]; ok {
								return fmt.Sprintf("{{nodes.%s.%s}}", sink, parts[2])
							}
						}
					}
					return match
				})
			}
			n.Prompt = rewriteAlias(n.Prompt)
			n.Goal = rewriteAlias(n.Goal)
			n.AcceptanceCriteria = rewriteAlias(n.AcceptanceCriteria)
			n.Condition = rewriteAlias(n.Condition)
		}
		for i := range expandedGates {
			for j, v := range expandedGates[i].Voters {
				if sink, ok := aliasSink[v]; ok {
					expandedGates[i].Voters[j] = sink
				}
			}
		}
	}

	p.Nodes = expandedNodes
	p.Gates = expandedGates
	return p, nil
}

func applyDefaults(p *Pipeline) {
	if p.Version == 0 {
		p.Version = 1
	}
	if p.Coordinator.Agent == "" {
		p.Coordinator.Agent = DefaultCoordinatorAgent
	}
	if p.Coordinator.Model == "" {
		p.Coordinator.Model = DefaultCoordinatorModel
	}
	if p.Coordinator.MaxTurnsPerNode <= 0 {
		p.Coordinator.MaxTurnsPerNode = 5
	}
	if p.Coordinator.MaxQuestionAnswers <= 0 {
		p.Coordinator.MaxQuestionAnswers = 12
	}
	if p.Coordinator.PermissionPolicy == "" {
		p.Coordinator.PermissionPolicy = PermissionPolicyYOLO
	}
	if p.Coordinator.OnBudgetExhausted == "" {
		p.Coordinator.OnBudgetExhausted = BudgetPolicyIncomplete
	}
	if p.Defaults.TimeoutSeconds <= 0 {
		p.Defaults.TimeoutSeconds = 1800
	}
	if p.Defaults.OnFailure == "" {
		p.Defaults.OnFailure = OnFailureFailFast
	}
	if p.Defaults.MaxConcurrency <= 0 {
		p.Defaults.MaxConcurrency = 4
	}
	for i := range p.Nodes {
		n := &p.Nodes[i]
		if n.Name == "" {
			n.Name = n.ID
		}
		if n.SessionMode == "" {
			n.SessionMode = SessionModeNew
		}
		if n.Agent == "" && n.SessionMode == SessionModeNew {
			n.Agent = "default"
		}
		if n.TimeoutSeconds <= 0 {
			n.TimeoutSeconds = p.Defaults.TimeoutSeconds
		}
		if n.OnFailure == "" {
			n.OnFailure = p.Defaults.OnFailure
		}
		if n.MaxRetries == 0 && p.Defaults.MaxRetries > 0 {
			n.MaxRetries = p.Defaults.MaxRetries
		}
		if n.PermissionPolicy == "" {
			n.PermissionPolicy = p.Coordinator.PermissionPolicy
		}
		n.SwarmMode = strings.ToLower(strings.TrimSpace(n.SwarmMode))
		if n.SwarmMode == "" && n.Swarm {
			n.SwarmMode = SwarmModeNexum
		}
		if n.SwarmMode == SwarmModeNexum || n.SwarmMode == SwarmModeNative {
			n.Swarm = true
		}
		for j := range n.DependsOn {
			if n.DependsOn[j].Outcome == "" {
				n.DependsOn[j].Outcome = OutcomeAccepted
			}
		}
		for j := range n.GateDependencies {
			if n.GateDependencies[j].RequiredPhase == "" {
				n.GateDependencies[j].RequiredPhase = "decided"
			}
		}
	}
}

// Validate checks structural, topological, session-continuity, gate, and template invariants.
func Validate(p Pipeline) (*ValidatedPlan, error) {
	if strings.TrimSpace(p.Name) == "" {
		return nil, fmt.Errorf("pipeline 'name' is required")
	}
	if len(p.Nodes) == 0 {
		return nil, fmt.Errorf("pipeline %q must define at least one node", p.Name)
	}
	switch p.Coordinator.PermissionPolicy {
	case PermissionPolicyYOLO, PermissionPolicyBoundedResearch, PermissionPolicyStrict:
	default:
		return nil, fmt.Errorf("invalid coordinator.permission_policy %q (want yolo, bounded_research, or strict)", p.Coordinator.PermissionPolicy)
	}
	switch p.Coordinator.OnBudgetExhausted {
	case BudgetPolicyIncomplete, BudgetPolicyFail, BudgetPolicyAccept:
	default:
		return nil, fmt.Errorf("invalid coordinator.on_budget_exhausted %q (want incomplete, fail, or accept)", p.Coordinator.OnBudgetExhausted)
	}

	nodesByID := make(map[string]NodeSpec, len(p.Nodes))
	for _, n := range p.Nodes {
		if !validIDRe.MatchString(n.ID) {
			return nil, fmt.Errorf("invalid node id %q (must match %s)", n.ID, validIDRe.String())
		}
		if _, dup := nodesByID[n.ID]; dup {
			return nil, fmt.Errorf("duplicate node id %q", n.ID)
		}
		if strings.TrimSpace(n.Prompt) == "" {
			return nil, fmt.Errorf("node %q must specify a non-empty prompt", n.ID)
		}
		switch n.SessionMode {
		case SessionModeNew:
		case SessionModeContinue, SessionModeFork:
			if strings.TrimSpace(n.SessionFrom) == "" {
				return nil, fmt.Errorf("node %q uses session_mode=%q and must set session_from", n.ID, n.SessionMode)
			}
		default:
			return nil, fmt.Errorf("node %q has invalid session_mode %q", n.ID, n.SessionMode)
		}
		switch n.PermissionPolicy {
		case PermissionPolicyYOLO, PermissionPolicyBoundedResearch, PermissionPolicyStrict:
		default:
			return nil, fmt.Errorf("node %q has invalid permission_policy %q", n.ID, n.PermissionPolicy)
		}
		switch n.SwarmMode {
		case "", SwarmModeNative, SwarmModeNexum:
		default:
			return nil, fmt.Errorf("node %q has invalid swarm_mode %q (want native or nexum)", n.ID, n.SwarmMode)
		}
		nodesByID[n.ID] = n
	}

	gatesByID := make(map[string]GateSpec, len(p.Gates))
	for _, g := range p.Gates {
		if !validIDRe.MatchString(g.ID) {
			return nil, fmt.Errorf("invalid gate id %q", g.ID)
		}
		if _, dup := gatesByID[g.ID]; dup {
			return nil, fmt.Errorf("duplicate gate id %q", g.ID)
		}
		if len(g.Voters) == 0 {
			return nil, fmt.Errorf("gate %q must declare at least one voter node", g.ID)
		}
		for _, v := range g.Voters {
			if _, ok := nodesByID[v]; !ok {
				return nil, fmt.Errorf("gate %q references unknown voter node %q", g.ID, v)
			}
		}
		if len(g.Options) < 2 {
			return nil, fmt.Errorf("gate %q must declare at least two options", g.ID)
		}
		gatesByID[g.ID] = g
	}

	// Build adjacency for topological sort (include gate voter -> gated node edges).
	inDegree := make(map[string]int, len(p.Nodes))
	adj := make(map[string][]string, len(p.Nodes))
	parents := make(map[string][]string, len(p.Nodes))
	addEdge := func(from, to string) {
		if !slices.Contains(adj[from], to) {
			adj[from] = append(adj[from], to)
			parents[to] = append(parents[to], from)
			inDegree[to]++
		}
	}

	for _, n := range p.Nodes {
		if _, exists := inDegree[n.ID]; !exists {
			inDegree[n.ID] = 0
		}
		seenDep := make(map[string]bool)
		for _, dep := range n.DependsOn {
			if dep.Node == n.ID {
				return nil, fmt.Errorf("node %q cannot depend on itself", n.ID)
			}
			if _, ok := nodesByID[dep.Node]; !ok {
				return nil, fmt.Errorf("node %q depends on unknown node %q", n.ID, dep.Node)
			}
			if seenDep[dep.Node] {
				return nil, fmt.Errorf("node %q lists duplicate dependency %q", n.ID, dep.Node)
			}
			seenDep[dep.Node] = true
			switch dep.Outcome {
			case OutcomeAccepted, OutcomeIncomplete, OutcomeRejected, OutcomeAny:
			default:
				return nil, fmt.Errorf("node %q dependency %q has invalid outcome %q", n.ID, dep.Node, dep.Outcome)
			}
			addEdge(dep.Node, n.ID)
		}
		for _, gd := range n.GateDependencies {
			g, ok := gatesByID[gd.Gate]
			if !ok {
				return nil, fmt.Errorf("node %q references unknown gate %q", n.ID, gd.Gate)
			}
			if gd.RequiredPhase == "decided" && gd.Option != "" && !slices.Contains(g.Options, gd.Option) {
				return nil, fmt.Errorf("node %q gate %q references undeclared option %q", n.ID, gd.Gate, gd.Option)
			}
			for _, v := range g.Voters {
				addEdge(v, n.ID)
			}
		}
		if n.SessionFrom != "" {
			if _, ok := nodesByID[n.SessionFrom]; !ok {
				return nil, fmt.Errorf("node %q session_from references unknown node %q", n.ID, n.SessionFrom)
			}
		}
	}

	// Kahn's topological sort + layer computation.
	var queue []string
	for _, n := range p.Nodes {
		if inDegree[n.ID] == 0 {
			queue = append(queue, n.ID)
		}
	}
	var topo []string
	var layers [][]string
	for len(queue) > 0 {
		layer := slices.Clone(queue)
		layers = append(layers, layer)
		var next []string
		for _, u := range layer {
			topo = append(topo, u)
			for _, v := range adj[u] {
				inDegree[v]--
				if inDegree[v] == 0 {
					next = append(next, v)
				}
			}
		}
		queue = next
	}
	if len(topo) != len(p.Nodes) {
		cycle := findCycle(p.Nodes, adj)
		return nil, fmt.Errorf("pipeline %q contains a cycle: %s", p.Name, strings.Join(cycle, " -> "))
	}

	// Compute transitive ancestors per node.
	ancestors := make(map[string]map[string]bool, len(p.Nodes))
	for _, id := range topo {
		anc := make(map[string]bool)
		for _, par := range parents[id] {
			anc[par] = true
			for gp := range ancestors[par] {
				anc[gp] = true
			}
		}
		ancestors[id] = anc
	}

	// Enforce session continuity & template invariants.
	// Track root conversation owner for every node so we catch concurrent continue_session conflicts.
	sessionRoot := make(map[string]string, len(p.Nodes))
	sessionMembers := make(map[string][]string)
	var warnings []string

	for _, id := range topo {
		n := nodesByID[id]
		switch n.SessionMode {
		case SessionModeNew, SessionModeFork:
			sessionRoot[id] = id
			if n.SessionMode == SessionModeFork && !ancestors[id][n.SessionFrom] {
				return nil, fmt.Errorf("node %q uses fork_session from %q, which is not in its depends_on ancestors", id, n.SessionFrom)
			}
		case SessionModeContinue:
			if !ancestors[id][n.SessionFrom] {
				return nil, fmt.Errorf("node %q uses continue_session from %q, which is not in its depends_on ancestors", id, n.SessionFrom)
			}
			root := sessionRoot[n.SessionFrom]
			sessionRoot[id] = root
			// Every other member on this same conversation root must be strictly ordered relative to id!
			for _, other := range sessionMembers[root] {
				if !ancestors[id][other] && !ancestors[other][id] {
					return nil, fmt.Errorf("concurrent continue_session conflict: nodes %q and %q both continue conversation %q without an ordering dependency (add depends_on or use fork_session)", other, id, root)
				}
			}
		}
		sessionMembers[sessionRoot[id]] = append(sessionMembers[sessionRoot[id]], id)

		// Validate {{...}} template tokens across prompt, goal, acceptance_criteria, and condition.
		for _, field := range []string{n.Prompt, n.Goal, n.AcceptanceCriteria, n.Condition} {
			for _, m := range templateTokenRe.FindAllStringSubmatch(field, -1) {
				expr := m[1]
				switch {
				case strings.HasPrefix(expr, "inputs."):
					key := strings.TrimPrefix(expr, "inputs.")
					if _, ok := p.Inputs[key]; !ok {
						warnings = append(warnings, fmt.Sprintf("node %q references undeclared input %q", id, key))
					}
				case strings.HasPrefix(expr, "nodes."):
					parts := strings.SplitN(expr, ".", 3)
					if len(parts) != 3 {
						return nil, fmt.Errorf("node %q has malformed template reference %q", id, expr)
					}
					refNode := parts[1]
					if _, ok := nodesByID[refNode]; !ok {
						return nil, fmt.Errorf("node %q template references unknown node %q", id, refNode)
					}
					if !ancestors[id][refNode] {
						return nil, fmt.Errorf("node %q template references node %q which is not an upstream ancestor", id, refNode)
					}
				case strings.HasPrefix(expr, "run."):
					// Built-in run metadata: run.id, run.workspace
				default:
					return nil, fmt.Errorf("node %q has unsupported template namespace %q", id, expr)
				}
			}
		}
	}

	// Validate optional template tokens in notify.comlink_contact (inputs.* and run.*).
	for _, m := range templateTokenRe.FindAllStringSubmatch(p.Notify.ComlinkContact, -1) {
		expr := m[1]
		switch {
		case strings.HasPrefix(expr, "inputs."):
			key := strings.TrimPrefix(expr, "inputs.")
			if _, ok := p.Inputs[key]; !ok {
				warnings = append(warnings, fmt.Sprintf("notify.comlink_contact references undeclared input %q", key))
			}
		case strings.HasPrefix(expr, "run."):
		default:
			return nil, fmt.Errorf("notify.comlink_contact has unsupported template namespace %q", expr)
		}
	}

	return &ValidatedPlan{
		Pipeline:  p,
		NodesByID: nodesByID,
		GatesByID: gatesByID,
		TopoOrder: topo,
		Layers:    layers,
		Ancestors: ancestors,
		Warnings:  warnings,
	}, nil
}

func findCycle(nodes []NodeSpec, adj map[string][]string) []string {
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int, len(nodes))
	parent := make(map[string]string, len(nodes))
	var cycle []string
	var dfs func(u string) bool
	dfs = func(u string) bool {
		state[u] = visiting
		for _, v := range adj[u] {
			if state[v] == visiting {
				cycle = []string{v}
				for cur := u; cur != v && cur != ""; cur = parent[cur] {
					cycle = append(cycle, cur)
				}
				cycle = append(cycle, v)
				slices.Reverse(cycle)
				return true
			}
			if state[v] == unvisited {
				parent[v] = u
				if dfs(v) {
					return true
				}
			}
		}
		state[u] = visited
		return false
	}
	for _, n := range nodes {
		if state[n.ID] == unvisited {
			if dfs(n.ID) {
				return cycle
			}
		}
	}
	return []string{"<cycle>"}
}

// NodeTemplateContext holds runtime values exposed to {{...}} templates.
type NodeTemplateContext struct {
	RunID     string
	Workspace string
	Inputs    map[string]string
	Nodes     map[string]NodeOutputContext
}

// NodeOutputContext exposes upstream node results to templates.
type NodeOutputContext struct {
	Output         string
	ConversationID string
	HandoffDigest  string
	Outcome        string
}

// RenderTemplate substitutes {{inputs.*}}, {{nodes.<id>.*}}, and {{run.*}} tokens.
func RenderTemplate(tmpl string, ctx NodeTemplateContext) string {
	return templateTokenRe.ReplaceAllStringFunc(tmpl, func(match string) string {
		sub := templateTokenRe.FindStringSubmatch(match)
		if len(sub) < 2 {
			return match
		}
		expr := sub[1]
		switch {
		case expr == "run.id":
			return ctx.RunID
		case expr == "run.workspace":
			return ctx.Workspace
		case strings.HasPrefix(expr, "inputs."):
			key := strings.TrimPrefix(expr, "inputs.")
			if v, ok := ctx.Inputs[key]; ok {
				return v
			}
			return ""
		case strings.HasPrefix(expr, "nodes."):
			parts := strings.SplitN(expr, ".", 3)
			if len(parts) != 3 {
				return match
			}
			nc, ok := ctx.Nodes[parts[1]]
			if !ok {
				return ""
			}
			switch parts[2] {
			case "output":
				return nc.Output
			case "conversation_id":
				return nc.ConversationID
			case "handoff_digest":
				return nc.HandoffDigest
			case "outcome":
				return nc.Outcome
			}
		}
		return match
	})
}

// ResolveInputs merges supplied inputs with pipeline defaults and checks required fields.
func ResolveInputs(p Pipeline, supplied map[string]string) (map[string]string, error) {
	resolved := make(map[string]string, len(p.Inputs)+len(supplied))
	for k, spec := range p.Inputs {
		if v, ok := supplied[k]; ok && v != "" {
			resolved[k] = v
		} else if spec.Default != "" {
			resolved[k] = spec.Default
		} else if spec.Required {
			return nil, fmt.Errorf("missing required pipeline input %q", k)
		}
	}
	for k, v := range supplied {
		if _, exists := resolved[k]; !exists {
			resolved[k] = v
		}
	}
	return resolved, nil
}

// EvaluateCondition evaluates simple safe condition expressions:
//   - empty => true
//   - contains(nodes.<id>.output, "SUBSTR") / !contains(...)
//   - nodes.<id>.outcome == "accepted" / != "accepted"
func EvaluateCondition(cond string, ctx NodeTemplateContext) (bool, error) {
	c := strings.TrimSpace(cond)
	if c == "" {
		return true, nil
	}
	negate := false
	if strings.HasPrefix(c, "!") {
		negate = true
		c = strings.TrimSpace(strings.TrimPrefix(c, "!"))
	}
	var res bool
	switch {
	case strings.HasPrefix(c, "contains(") && strings.HasSuffix(c, ")"):
		inner := strings.TrimSuffix(strings.TrimPrefix(c, "contains("), ")")
		parts := strings.SplitN(inner, ",", 2)
		if len(parts) != 2 {
			return false, fmt.Errorf("invalid contains() condition %q", cond)
		}
		lhs := RenderTemplate("{{"+strings.TrimSpace(parts[0])+"}}", ctx)
		rhs := strings.Trim(strings.TrimSpace(parts[1]), `"'`)
		res = strings.Contains(lhs, rhs)
	case strings.Contains(c, "=="):
		parts := strings.SplitN(c, "==", 2)
		lhs := RenderTemplate("{{"+strings.TrimSpace(parts[0])+"}}", ctx)
		rhs := strings.Trim(strings.TrimSpace(parts[1]), `"'`)
		res = strings.TrimSpace(lhs) == rhs
	case strings.Contains(c, "!="):
		parts := strings.SplitN(c, "!=", 2)
		lhs := RenderTemplate("{{"+strings.TrimSpace(parts[0])+"}}", ctx)
		rhs := strings.Trim(strings.TrimSpace(parts[1]), `"'`)
		res = strings.TrimSpace(lhs) != rhs
	default:
		return false, fmt.Errorf("unsupported condition syntax %q", cond)
	}
	if negate {
		return !res, nil
	}
	return res, nil
}
