// Package schema parses, composes (`uses:` sub-DAGs), validates, and renders
// declarative YAML/JSON DAG specifications for nectere (Nectere).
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
	SessionModeNew, SessionModeContinue, SessionModeFork                          = "new_session", "continue_session", "fork_session"
	OutcomeAccepted, OutcomeIncomplete, OutcomeRejected, OutcomeAny               = "accepted", "incomplete", "rejected", "any"
	PermissionPolicyYOLO, PermissionPolicyBoundedResearch, PermissionPolicyStrict = "yolo", "bounded_research", "strict"
	OnFailureFailFast, OnFailureContinue                                          = "fail_fast", "continue"
	BudgetPolicyIncomplete, BudgetPolicyFail, BudgetPolicyAccept                  = "incomplete", "fail", "accept"
	DefaultCoordinatorAgent, DefaultCoordinatorModel                              = "dag-coordinator", "Gemini Pro"
	SwarmModeNative, SwarmModeNexum                                               = "native", "nexum"
)

var (
	validIDRe       = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	templateTokenRe = regexp.MustCompile(`\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}`)
	validPolicies   = []string{PermissionPolicyYOLO, PermissionPolicyBoundedResearch, PermissionPolicyStrict}
	validBudgets    = []string{BudgetPolicyIncomplete, BudgetPolicyFail, BudgetPolicyAccept}
	validSessions   = []string{SessionModeNew, SessionModeContinue, SessionModeFork}
	validSwarm      = []string{"", SwarmModeNative, SwarmModeNexum}
	validOutcomes   = []string{OutcomeAccepted, OutcomeIncomplete, OutcomeRejected, OutcomeAny}
)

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
	SourcePath  string               `yaml:"-" json:"source_path,omitempty"`
}

type InputSpec struct {
	Type        string `yaml:"type,omitempty" json:"type,omitempty"`
	Required    bool   `yaml:"required,omitempty" json:"required,omitempty"`
	Default     string `yaml:"default,omitempty" json:"default,omitempty"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
}

type CoordinatorSpec struct {
	Enabled            *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Agent              string `yaml:"agent,omitempty" json:"agent,omitempty"`
	Model              string `yaml:"model,omitempty" json:"model,omitempty"`
	MaxTurnsPerNode    int    `yaml:"max_turns_per_node,omitempty" json:"max_turns_per_node,omitempty"`
	MaxQuestionAnswers int    `yaml:"max_question_answers,omitempty" json:"max_question_answers,omitempty"`
	PermissionPolicy   string `yaml:"permission_policy,omitempty" json:"permission_policy,omitempty"`
	OnBudgetExhausted  string `yaml:"on_budget_exhausted,omitempty" json:"on_budget_exhausted,omitempty"`
}

func (c CoordinatorSpec) IsEnabled() bool { return c.Enabled == nil || *c.Enabled }

type NodeDefaults struct {
	TimeoutSeconds int    `yaml:"timeout_seconds,omitempty" json:"timeout_seconds,omitempty"`
	OnFailure      string `yaml:"on_failure,omitempty" json:"on_failure,omitempty"`
	MaxRetries     int    `yaml:"max_retries,omitempty" json:"max_retries,omitempty"`
	MaxConcurrency int    `yaml:"max_concurrency,omitempty" json:"max_concurrency,omitempty"`
}

type NotifySpec struct {
	ComlinkContact string `yaml:"comlink_contact,omitempty" json:"comlink_contact,omitempty"`
	OnComplete     bool   `yaml:"on_complete,omitempty" json:"on_complete,omitempty"`
	OnFailure      bool   `yaml:"on_failure,omitempty" json:"on_failure,omitempty"`
}

type GateSpec struct {
	ID        string            `yaml:"id" json:"id"`
	Purpose   string            `yaml:"purpose,omitempty" json:"purpose,omitempty"`
	Voters    []string          `yaml:"voters" json:"voters"`
	Options   []string          `yaml:"options" json:"options"`
	Weights   map[string]uint64 `yaml:"weights,omitempty" json:"weights,omitempty"`
	AllowVeto bool              `yaml:"allow_veto,omitempty" json:"allow_veto,omitempty"`
	Quorum    uint64            `yaml:"quorum,omitempty" json:"quorum,omitempty"`
}

type DependencySpec struct {
	Node    string `yaml:"node" json:"node"`
	Outcome string `yaml:"outcome,omitempty" json:"outcome,omitempty"`
}

type DependencyList []DependencySpec

func (d *DependencyList) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.SequenceNode {
		return fmt.Errorf("depends_on must be a sequence, got kind %v", value.Kind)
	}
	out := make([]DependencySpec, 0, len(value.Content))
	for _, item := range value.Content {
		var dep DependencySpec
		var err error
		if item.Kind == yaml.ScalarNode {
			err = item.Decode(&dep.Node)
		} else if item.Kind == yaml.MappingNode {
			err = item.Decode(&dep)
		} else {
			return fmt.Errorf("depends_on item must be a node ID string or {node, outcome} mapping")
		}
		if err != nil {
			return err
		}
		dep.Node = strings.TrimSpace(dep.Node)
		defaultStr(&dep.Outcome, OutcomeAccepted)
		out = append(out, dep)
	}
	*d = out
	return nil
}

type GateDependencySpec struct {
	Gate          string `yaml:"gate" json:"gate"`
	RequiredPhase string `yaml:"required_phase,omitempty" json:"required_phase,omitempty"`
	Option        string `yaml:"option,omitempty" json:"option,omitempty"`
}

type NodeSpec struct {
	ID                 string               `yaml:"id" json:"id"`
	Name               string               `yaml:"name,omitempty" json:"name,omitempty"`
	DependsOn          DependencyList       `yaml:"depends_on,omitempty" json:"depends_on,omitempty"`
	GateDependencies   []GateDependencySpec `yaml:"gate_dependencies,omitempty" json:"gate_dependencies,omitempty"`
	Agent              string               `yaml:"agent,omitempty" json:"agent,omitempty"`
	LeaseWorker        string               `yaml:"lease_worker,omitempty" json:"lease_worker,omitempty"`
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
	Uses               string               `yaml:"uses,omitempty" json:"uses,omitempty"`
	With               map[string]string    `yaml:"with,omitempty" json:"with,omitempty"`
}

func (n *NodeSpec) UnmarshalYAML(value *yaml.Node) error {
	type plainNode NodeSpec
	var parsed plainNode
	if err := value.Decode(&parsed); err != nil {
		return err
	}
	if parsed.LeaseWorker != "" && value.Kind == yaml.MappingNode {
		for i := 0; i < len(value.Content); i += 2 {
			key := value.Content[i].Value
			switch key {
			case "id", "name", "depends_on", "gate_dependencies", "lease_worker", "goal",
				"acceptance_criteria", "condition", "on_failure", "timeout_seconds", "max_retries", "session_mode":
			default:
				return fmt.Errorf("node %q: field %q is unsupported for a lease_worker", parsed.ID, key)
			}
		}
	}
	*n = NodeSpec(parsed)
	return nil
}

type ValidatedPlan struct {
	Pipeline  Pipeline
	NodesByID map[string]NodeSpec
	GatesByID map[string]GateSpec
	TopoOrder []string
	Layers    [][]string
	Ancestors map[string]map[string]bool
	Warnings  []string
}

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

func ParseAndValidate(raw []byte, sourcePath string) (*ValidatedPlan, error) {
	var p Pipeline
	if err := yaml.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("parse pipeline YAML/JSON: %w", err)
	}
	p.SourcePath = sourcePath
	var stack []string
	if sourcePath != "" {
		stack = []string{filepath.Clean(sourcePath)}
	}
	expanded, err := expandSubDAGs(p, filepath.Dir(sourcePath), stack)
	if err != nil {
		return nil, err
	}
	applyDefaults(&expanded)
	return Validate(expanded)
}

func mapOrKeep(m map[string]string, k string) string {
	if v, ok := m[k]; ok {
		return v
	}
	return k
}

func nodeTextFields(n *NodeSpec) []*string {
	return []*string{&n.Prompt, &n.Goal, &n.AcceptanceCriteria, &n.Condition}
}

func replaceTokens(s string, fn func(expr, match string) string) string {
	return templateTokenRe.ReplaceAllStringFunc(s, func(match string) string {
		if sub := templateTokenRe.FindStringSubmatch(match); len(sub) >= 2 {
			return fn(sub[1], match)
		}
		return match
	})
}

func rewriteTemplates(s string, inputs, nodeAlias map[string]string) string {
	return replaceTokens(s, func(expr, match string) string {
		if len(inputs) > 0 && strings.HasPrefix(expr, "inputs.") {
			if bound, ok := inputs[strings.TrimPrefix(expr, "inputs.")]; ok {
				return bound
			}
		}
		if strings.HasPrefix(expr, "nodes.") {
			if parts := strings.SplitN(expr, ".", 3); len(parts) == 3 {
				if mapped, ok := nodeAlias[parts[1]]; ok {
					return fmt.Sprintf("{{nodes.%s.%s}}", mapped, parts[2])
				}
			}
		}
		return match
	})
}

func resolveInputMap(specs map[string]InputSpec, supplied map[string]string, allowEmpty bool, missingErr func(string) error) (map[string]string, error) {
	out := make(map[string]string, len(specs)+len(supplied))
	for k, spec := range specs {
		if v, ok := supplied[k]; ok && (allowEmpty || v != "") {
			out[k] = v
		} else if spec.Default != "" {
			out[k] = spec.Default
		} else if spec.Required {
			return nil, missingErr(k)
		}
	}
	for k, v := range supplied {
		if _, exists := out[k]; !exists || allowEmpty {
			out[k] = v
		}
	}
	return out, nil
}

func remapNodesAndGates(nodes []NodeSpec, gates []GateSpec, inputs, nodeMap map[string]string) {
	for i := range nodes {
		n := &nodes[i]
		for j, dep := range n.DependsOn {
			n.DependsOn[j].Node = mapOrKeep(nodeMap, dep.Node)
		}
		n.SessionFrom = mapOrKeep(nodeMap, n.SessionFrom)
		for _, fp := range nodeTextFields(n) {
			*fp = rewriteTemplates(*fp, inputs, nodeMap)
		}
	}
	for i := range gates {
		for j, v := range gates[i].Voters {
			gates[i].Voters[j] = mapOrKeep(nodeMap, v)
		}
	}
}

func expandSubDAGs(p Pipeline, baseDir string, includeStack []string) (Pipeline, error) {
	if !slices.ContainsFunc(p.Nodes, func(n NodeSpec) bool { return strings.TrimSpace(n.Uses) != "" }) {
		return p, nil
	}
	aliasSink := make(map[string]string)
	var expandedNodes []NodeSpec
	expandedGates := slices.Clone(p.Gates)
	for _, n := range p.Nodes {
		if strings.TrimSpace(n.Uses) == "" {
			expandedNodes = append(expandedNodes, n)
			continue
		}
		if n.LeaseWorker != "" {
			return Pipeline{}, fmt.Errorf("node %q cannot combine uses and lease_worker", n.ID)
		}
		nodes, gates, sink, err := expandUsesNode(n, baseDir, includeStack)
		if err != nil {
			return Pipeline{}, err
		}
		aliasSink[n.ID] = sink
		expandedNodes = append(expandedNodes, nodes...)
		expandedGates = append(expandedGates, gates...)
	}
	remapNodesAndGates(expandedNodes, expandedGates, nil, aliasSink)
	p.Nodes, p.Gates = expandedNodes, expandedGates
	return p, nil
}

func expandUsesNode(n NodeSpec, baseDir string, includeStack []string) ([]NodeSpec, []GateSpec, string, error) {
	if !validIDRe.MatchString(n.ID) {
		return nil, nil, "", fmt.Errorf("invalid sub-DAG node id %q", n.ID)
	}
	refPath := n.Uses
	if !filepath.IsAbs(refPath) {
		if baseDir == "" {
			return nil, nil, "", fmt.Errorf("node %q uses relative path %q without a base directory", n.ID, refPath)
		}
		refPath = filepath.Join(baseDir, refPath)
	}
	cleanRef := filepath.Clean(refPath)
	if slices.Contains(includeStack, cleanRef) {
		return nil, nil, "", fmt.Errorf("circular sub-DAG include detected: %s -> %s", strings.Join(includeStack, " -> "), cleanRef)
	}
	childBytes, err := os.ReadFile(cleanRef)
	if err != nil {
		return nil, nil, "", fmt.Errorf("node %q load sub-DAG %q: %w", n.ID, cleanRef, err)
	}
	var child Pipeline
	if err := yaml.Unmarshal(childBytes, &child); err != nil {
		return nil, nil, "", fmt.Errorf("node %q parse sub-DAG %q: %w", n.ID, cleanRef, err)
	}
	if child, err = expandSubDAGs(child, filepath.Dir(cleanRef), append(slices.Clone(includeStack), cleanRef)); err != nil {
		return nil, nil, "", err
	}
	if len(child.Nodes) == 0 {
		return nil, nil, "", fmt.Errorf("sub-DAG %q referenced by node %q has no nodes", cleanRef, n.ID)
	}
	bindings, err := resolveInputMap(child.Inputs, n.With, true, func(k string) error {
		return fmt.Errorf("node %q sub-DAG %q missing required input %q in 'with:'", n.ID, n.Uses, k)
	})
	if err != nil {
		return nil, nil, "", err
	}

	prefix := n.ID + "__"
	childIDMap, childGateMap, hasOutgoing := make(map[string]string, len(child.Nodes)), make(map[string]string, len(child.Gates)), make(map[string]bool, len(child.Nodes))
	for _, cn := range child.Nodes {
		childIDMap[cn.ID] = prefix + cn.ID
		for _, dep := range cn.DependsOn {
			hasOutgoing[dep.Node] = true
		}
	}
	gates := make([]GateSpec, len(child.Gates))
	for i, cg := range child.Gates {
		ng := cg
		ng.ID, ng.Voters = prefix+cg.ID, slices.Clone(cg.Voters)
		childGateMap[cg.ID] = ng.ID
		if len(cg.Weights) > 0 {
			ng.Weights = make(map[string]uint64, len(cg.Weights))
			for k, w := range cg.Weights {
				ng.Weights[mapOrKeep(childIDMap, k)] = w
			}
		}
		gates[i] = ng
	}
	lastSink := ""
	nodes := make([]NodeSpec, len(child.Nodes))
	for i, cn := range child.Nodes {
		if !hasOutgoing[cn.ID] {
			lastSink = childIDMap[cn.ID]
		}
		nn := cn
		nn.ID = childIDMap[cn.ID]
		defaultStr(&nn.Name, cn.ID)
		if n.Name != "" {
			nn.Name = n.Name + " / " + nn.Name
		}
		if len(cn.DependsOn) == 0 {
			nn.DependsOn = slices.Clone(n.DependsOn)
			nn.GateDependencies = append(slices.Clone(n.GateDependencies), nn.GateDependencies...)
		}
		for j, gd := range nn.GateDependencies {
			nn.GateDependencies[j].Gate = mapOrKeep(childGateMap, gd.Gate)
		}
		nodes[i] = nn
	}
	remapNodesAndGates(nodes, gates, bindings, childIDMap)
	if lastSink == "" {
		lastSink = childIDMap[child.Nodes[len(child.Nodes)-1].ID]
	}
	return nodes, gates, lastSink, nil
}

func defaultStr(dst *string, val string) {
	if *dst == "" {
		*dst = val
	}
}
func defaultInt(dst *int, val int) {
	if *dst <= 0 {
		*dst = val
	}
}

func applyDefaults(p *Pipeline) {
	defaultInt(&p.Version, 1)
	defaultStr(&p.Coordinator.Agent, DefaultCoordinatorAgent)
	defaultStr(&p.Coordinator.Model, DefaultCoordinatorModel)
	defaultInt(&p.Coordinator.MaxTurnsPerNode, 5)
	defaultInt(&p.Coordinator.MaxQuestionAnswers, 12)
	defaultStr(&p.Coordinator.PermissionPolicy, PermissionPolicyYOLO)
	defaultStr(&p.Coordinator.OnBudgetExhausted, BudgetPolicyIncomplete)
	defaultInt(&p.Defaults.TimeoutSeconds, 1800)
	defaultStr(&p.Defaults.OnFailure, OnFailureFailFast)
	defaultInt(&p.Defaults.MaxConcurrency, 4)

	for i := range p.Nodes {
		n := &p.Nodes[i]
		defaultStr(&n.Name, n.ID)
		defaultStr(&n.SessionMode, SessionModeNew)
		if n.LeaseWorker == "" && n.SessionMode == SessionModeNew {
			defaultStr(&n.Agent, "default")
		}
		defaultInt(&n.TimeoutSeconds, p.Defaults.TimeoutSeconds)
		defaultStr(&n.OnFailure, p.Defaults.OnFailure)
		defaultInt(&n.MaxRetries, p.Defaults.MaxRetries)
		if n.LeaseWorker == "" {
			defaultStr(&n.PermissionPolicy, p.Coordinator.PermissionPolicy)
		}
		n.SwarmMode = strings.ToLower(strings.TrimSpace(n.SwarmMode))
		if n.SwarmMode == "" && n.Swarm {
			n.SwarmMode = SwarmModeNexum
		}
		n.Swarm = n.Swarm || n.SwarmMode == SwarmModeNexum || n.SwarmMode == SwarmModeNative
		for j := range n.DependsOn {
			defaultStr(&n.DependsOn[j].Outcome, OutcomeAccepted)
		}
		for j := range n.GateDependencies {
			defaultStr(&n.GateDependencies[j].RequiredPhase, "decided")
		}
	}
}

func Validate(p Pipeline) (*ValidatedPlan, error) {
	checkRule := func(ok bool, format string, args ...any) error {
		if ok {
			return nil
		}
		return fmt.Errorf(format, args...)
	}
	firstErr := func(errs ...error) error {
		for _, err := range errs {
			if err != nil {
				return err
			}
		}
		return nil
	}
	if err := firstErr(
		checkRule(strings.TrimSpace(p.Name) != "", "pipeline 'name' is required"),
		checkRule(len(p.Nodes) > 0, "pipeline %q must define at least one node", p.Name),
		checkRule(slices.Contains(validPolicies, p.Coordinator.PermissionPolicy), "invalid coordinator.permission_policy %q (want yolo, bounded_research, or strict)", p.Coordinator.PermissionPolicy),
		checkRule(slices.Contains(validBudgets, p.Coordinator.OnBudgetExhausted), "invalid coordinator.on_budget_exhausted %q (want incomplete, fail, or accept)", p.Coordinator.OnBudgetExhausted),
	); err != nil {
		return nil, err
	}

	nodesByID := make(map[string]NodeSpec, len(p.Nodes))
	for _, n := range p.Nodes {
		_, dup := nodesByID[n.ID]
		if err := firstErr(
			checkRule(validIDRe.MatchString(n.ID), "invalid node id %q (must match %s)", n.ID, validIDRe.String()),
			checkRule(!dup, "duplicate node id %q", n.ID),
			checkRule(n.LeaseWorker != "" || strings.TrimSpace(n.Prompt) != "", "node %q must specify a non-empty prompt", n.ID),
			checkRule(slices.Contains(validSessions, n.SessionMode), "node %q has invalid session_mode %q", n.ID, n.SessionMode),
			checkRule(n.SessionMode == SessionModeNew || strings.TrimSpace(n.SessionFrom) != "", "node %q uses session_mode=%q and must set session_from", n.ID, n.SessionMode),
			checkRule((n.LeaseWorker != "" && n.PermissionPolicy == "") || slices.Contains(validPolicies, n.PermissionPolicy), "node %q has invalid permission_policy %q", n.ID, n.PermissionPolicy),
			checkRule(slices.Contains(validSwarm, n.SwarmMode), "node %q has invalid swarm_mode %q (want native or nexum)", n.ID, n.SwarmMode),
			validateConditionSyntax(n.ID, n.Condition),
		); err != nil {
			return nil, err
		}
		if n.LeaseWorker != "" {
			if !validIDRe.MatchString(n.LeaseWorker) {
				return nil, fmt.Errorf("node %q has invalid lease_worker profile name %q", n.ID, n.LeaseWorker)
			}
			if n.Agent != "" || n.Model != "" || n.Prompt != "" || n.SessionMode != SessionModeNew || n.SessionFrom != "" ||
				n.Swarm || n.SwarmMode != "" || n.PermissionPolicy != "" || n.Uses != "" {
				return nil, fmt.Errorf("node %q cannot combine lease_worker with agent, prompt, model, conversation, swarm, permission_policy or uses settings", n.ID)
			}
		}
		nodesByID[n.ID] = n
	}

	gatesByID := make(map[string]GateSpec, len(p.Gates))
	for _, g := range p.Gates {
		_, dup := gatesByID[g.ID]
		if err := firstErr(
			checkRule(validIDRe.MatchString(g.ID), "invalid gate id %q", g.ID),
			checkRule(!dup, "duplicate gate id %q", g.ID),
			checkRule(len(g.Voters) > 0, "gate %q must declare at least one voter node", g.ID),
			checkRule(len(g.Options) >= 2, "gate %q must declare at least two options", g.ID),
		); err != nil {
			return nil, err
		}
		for _, v := range g.Voters {
			if _, ok := nodesByID[v]; !ok {
				return nil, fmt.Errorf("gate %q references unknown voter node %q", g.ID, v)
			}
		}
		gatesByID[g.ID] = g
	}

	inDegree, adj, parents := make(map[string]int, len(p.Nodes)), make(map[string][]string, len(p.Nodes)), make(map[string][]string, len(p.Nodes))
	addEdge := func(from, to string) {
		if !slices.Contains(adj[from], to) {
			adj[from], parents[to] = append(adj[from], to), append(parents[to], from)
			inDegree[to]++
		}
	}
	for _, n := range p.Nodes {
		seenDep := make(map[string]bool)
		for _, dep := range n.DependsOn {
			_, known := nodesByID[dep.Node]
			if err := firstErr(
				checkRule(dep.Node != n.ID, "node %q cannot depend on itself", n.ID),
				checkRule(known, "node %q depends on unknown node %q", n.ID, dep.Node),
				checkRule(!seenDep[dep.Node], "node %q lists duplicate dependency %q", n.ID, dep.Node),
				checkRule(slices.Contains(validOutcomes, dep.Outcome), "node %q dependency %q has invalid outcome %q", n.ID, dep.Node, dep.Outcome),
			); err != nil {
				return nil, err
			}
			seenDep[dep.Node] = true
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
			source, ok := nodesByID[n.SessionFrom]
			if !ok {
				return nil, fmt.Errorf("node %q session_from references unknown node %q", n.ID, n.SessionFrom)
			}
			if source.LeaseWorker != "" {
				return nil, fmt.Errorf("node %q session_from references lease_worker %q, which has no conversation", n.ID, n.SessionFrom)
			}
		}
	}

	var queue, topo []string
	for _, n := range p.Nodes {
		if inDegree[n.ID] == 0 {
			queue = append(queue, n.ID)
		}
	}
	var layers [][]string
	for len(queue) > 0 {
		layers = append(layers, queue)
		var next []string
		for _, u := range queue {
			topo = append(topo, u)
			for _, v := range adj[u] {
				if inDegree[v]--; inDegree[v] == 0 {
					next = append(next, v)
				}
			}
		}
		queue = next
	}
	if len(topo) != len(p.Nodes) {
		return nil, fmt.Errorf("pipeline %q contains a cycle: %s", p.Name, strings.Join(findCycle(p.Nodes, adj), " -> "))
	}

	ancestors, sessionRoot, sessionMembers := make(map[string]map[string]bool, len(p.Nodes)), make(map[string]string, len(p.Nodes)), make(map[string][]string)
	var warnings []string
	for _, id := range topo {
		anc := make(map[string]bool)
		for _, par := range parents[id] {
			anc[par] = true
			for gp := range ancestors[par] {
				anc[gp] = true
			}
		}
		ancestors[id] = anc

		n := nodesByID[id]
		if (n.SessionMode == SessionModeContinue || n.SessionMode == SessionModeFork) && !anc[n.SessionFrom] {
			return nil, fmt.Errorf("node %q uses %s from %q, which is not in its depends_on ancestors", id, n.SessionMode, n.SessionFrom)
		}
		if n.SessionMode == SessionModeContinue {
			root := sessionRoot[n.SessionFrom]
			sessionRoot[id] = root
			for _, other := range sessionMembers[root] {
				if !anc[other] && !ancestors[other][id] {
					return nil, fmt.Errorf("concurrent continue_session conflict: nodes %q and %q both continue conversation %q without an ordering dependency (add depends_on or use fork_session)", other, id, root)
				}
			}
		} else {
			sessionRoot[id] = id
		}
		sessionMembers[sessionRoot[id]] = append(sessionMembers[sessionRoot[id]], id)

		for _, fp := range nodeTextFields(&n) {
			if err := validateTemplateField(fmt.Sprintf("node %q", id), *fp, p.Inputs, nodesByID, anc, &warnings); err != nil {
				return nil, err
			}
		}
	}

	if err := validateTemplateField("notify.comlink_contact", p.Notify.ComlinkContact, p.Inputs, nil, nil, &warnings); err != nil {
		return nil, err
	}
	return &ValidatedPlan{p, nodesByID, gatesByID, topo, layers, ancestors, warnings}, nil
}

func validateTemplateField(owner, text string, inputs map[string]InputSpec, nodes map[string]NodeSpec, anc map[string]bool, warnings *[]string) error {
	for _, m := range templateTokenRe.FindAllStringSubmatch(text, -1) {
		expr := m[1]
		switch {
		case strings.HasPrefix(expr, "inputs."):
			key := strings.TrimPrefix(expr, "inputs.")
			if _, ok := inputs[key]; !ok {
				*warnings = append(*warnings, fmt.Sprintf("%s references undeclared input %q", owner, key))
			}
		case nodes != nil && strings.HasPrefix(expr, "nodes."):
			parts := strings.SplitN(expr, ".", 3)
			if len(parts) != 3 {
				return fmt.Errorf("%s has malformed template reference %q", owner, expr)
			}
			if _, ok := nodes[parts[1]]; !ok {
				return fmt.Errorf("%s template references unknown node %q", owner, parts[1])
			}
			if anc != nil && !anc[parts[1]] {
				return fmt.Errorf("%s template references node %q which is not an upstream ancestor", owner, parts[1])
			}
		case strings.HasPrefix(expr, "run."):
		default:
			return fmt.Errorf("%s has unsupported template namespace %q", owner, expr)
		}
	}
	return nil
}

func findCycle(nodes []NodeSpec, adj map[string][]string) []string {
	state := make(map[string]int, len(nodes))
	var path []string
	var dfs func(string) []string
	dfs = func(u string) []string {
		if state[u] != 0 {
			return nil
		}
		state[u] = 1
		path = append(path, u)
		for _, v := range adj[u] {
			if state[v] == 1 {
				return append(slices.Clone(path[slices.Index(path, v):]), v)
			}
			if c := dfs(v); c != nil {
				return c
			}
		}
		path, state[u] = path[:len(path)-1], 2
		return nil
	}
	for _, n := range nodes {
		if c := dfs(n.ID); c != nil {
			return c
		}
	}
	return []string{"<cycle>"}
}

type NodeTemplateContext struct {
	RunID, Workspace string
	Inputs           map[string]string
	Nodes            map[string]NodeOutputContext
}
type NodeOutputContext struct {
	Output, ConversationID, HandoffDigest, Outcome string
}

func RenderTemplate(tmpl string, ctx NodeTemplateContext) string {
	return replaceTokens(tmpl, func(expr, match string) string {
		switch {
		case expr == "run.id":
			return ctx.RunID
		case expr == "run.workspace":
			return ctx.Workspace
		case strings.HasPrefix(expr, "inputs."):
			return ctx.Inputs[strings.TrimPrefix(expr, "inputs.")]
		case strings.HasPrefix(expr, "nodes."):
			parts := strings.SplitN(expr, ".", 3)
			if len(parts) != 3 {
				return match
			}
			nc, ok := ctx.Nodes[parts[1]]
			if !ok {
				return ""
			}
			if v, ok := map[string]string{"output": nc.Output, "conversation_id": nc.ConversationID, "handoff_digest": nc.HandoffDigest, "outcome": nc.Outcome}[parts[2]]; ok {
				return v
			}
		}
		return match
	})
}

func ResolveInputs(p Pipeline, supplied map[string]string) (map[string]string, error) {
	return resolveInputMap(p.Inputs, supplied, false, func(k string) error {
		return fmt.Errorf("missing required pipeline input %q", k)
	})
}

func EvaluateCondition(cond string, ctx NodeTemplateContext) (bool, error) {
	c := strings.TrimSpace(cond)
	if c == "" {
		return true, nil
	}
	c, negate := strings.TrimSpace(strings.TrimPrefix(c, "!")), strings.HasPrefix(c, "!")
	eval := func(s string) string { return RenderTemplate("{{"+strings.TrimSpace(s)+"}}", ctx) }
	unquote := func(s string) string { return strings.Trim(strings.TrimSpace(s), `"'`) }
	var res bool
	switch {
	case strings.HasPrefix(c, "contains(") && strings.HasSuffix(c, ")"):
		parts := strings.SplitN(strings.TrimSuffix(strings.TrimPrefix(c, "contains("), ")"), ",", 2)
		if len(parts) != 2 {
			return false, fmt.Errorf("invalid contains() condition %q", cond)
		}
		res = strings.Contains(eval(parts[0]), unquote(parts[1]))
	case strings.Contains(c, "=="), strings.Contains(c, "!="):
		op := "!="
		if strings.Contains(c, "==") {
			op = "=="
		}
		parts := strings.SplitN(c, op, 2)
		res = (strings.TrimSpace(eval(parts[0])) == unquote(parts[1])) == (op == "==")
	default:
		return false, fmt.Errorf("unsupported condition syntax %q", cond)
	}
	return res != negate, nil
}

func validateConditionSyntax(nodeID, cond string) error {
	c := strings.TrimSpace(cond)
	if c == "" {
		return nil
	}
	if strings.Contains(c, "&&") || strings.Contains(c, "||") {
		return fmt.Errorf("node %q has unsupported compound condition %q (&& and || are not supported)", nodeID, cond)
	}
	c = strings.TrimSpace(strings.TrimPrefix(c, "!"))
	if c == "" || strings.HasPrefix(c, "!") {
		return fmt.Errorf("node %q has invalid condition %q", nodeID, cond)
	}
	switch {
	case strings.HasPrefix(c, "contains("):
		if !strings.HasSuffix(c, ")") {
			return fmt.Errorf("node %q has malformed contains() condition %q", nodeID, cond)
		}
		parts := strings.SplitN(strings.TrimSuffix(strings.TrimPrefix(c, "contains("), ")"), ",", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return fmt.Errorf("node %q has malformed contains() condition %q", nodeID, cond)
		}
	case strings.Contains(c, "=="), strings.Contains(c, "!="):
		op := "!="
		if strings.Contains(c, "==") {
			op = "=="
		}
		parts := strings.SplitN(c, op, 2)
		if strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			return fmt.Errorf("node %q has malformed comparison condition %q", nodeID, cond)
		}
	default:
		return fmt.Errorf("node %q has unsupported condition syntax %q (expected single !, contains(a, b), a == b, or a != b)", nodeID, cond)
	}
	return nil
}
