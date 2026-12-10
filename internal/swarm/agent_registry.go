package swarm

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/internal/schema"
	"gopkg.in/yaml.v3"
)

// CommandSpec describes a Style #3 executable agent binary/sidecar command.
type CommandSpec struct {
	Command        string            `json:"command,omitempty" yaml:"command,omitempty"`
	Binary         string            `json:"binary,omitempty" yaml:"binary,omitempty"`
	Args           []string          `json:"args,omitempty" yaml:"args,omitempty"`
	Env            map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	WorkDir        string            `json:"work_dir,omitempty" yaml:"work_dir,omitempty"`
	Protocol       string            `json:"protocol,omitempty" yaml:"protocol,omitempty"`
	TimeoutSeconds int               `json:"timeout_seconds,omitempty" yaml:"timeout_seconds,omitempty"`
}

// EffectiveCommand returns the resolved command/binary path for a Style #3 CommandSpec.
func (c *CommandSpec) EffectiveCommand() string {
	if c == nil {
		return ""
	}
	if cmd := strings.TrimSpace(c.Command); cmd != "" {
		return cmd
	}
	return strings.TrimSpace(c.Binary)
}

// AgentDescriptor is the data-driven metadata record parsed from
// agents/<name>/{agent.json,config.yaml,agent.md}.
type AgentDescriptor struct {
	Name                    string       `json:"name"`
	Description             string       `json:"description,omitempty"`
	Path                    string       `json:"path,omitempty"`
	Dir                     string       `json:"dir,omitempty"`
	MainAgent               bool         `json:"main_agent"`
	Subagent                bool         `json:"subagent"`
	Hidden                  bool         `json:"hidden,omitempty"`
	ProviderName            string       `json:"provider_name,omitempty"`
	ConfigPath              string       `json:"config_path,omitempty"`
	CommandSpec             *CommandSpec `json:"command_spec,omitempty"`
	Model                   string       `json:"model,omitempty"`
	QuotaClass              string       `json:"quota_class,omitempty"`
	CapabilityTags          []string     `json:"capability_tags,omitempty"`
	DomainRoles             []string     `json:"domain_roles,omitempty"`
	KickoffTemplate         string       `json:"kickoff_template,omitempty"`
	DefaultRole             string       `json:"default_role,omitempty"`
	DefaultPermissionPolicy string       `json:"default_permission_policy,omitempty"`
	Tools                   []string     `json:"tools,omitempty"`
	ReadOnly                bool         `json:"read_only,omitempty"`
	Style                   string       `json:"style,omitempty"` // "main" | "subagent" | "executable"
}

// Clone returns a deep copy of the AgentDescriptor safe for concurrent reads.
func (d AgentDescriptor) Clone() AgentDescriptor {
	out := d
	out.CapabilityTags = slices.Clone(d.CapabilityTags)
	out.DomainRoles = slices.Clone(d.DomainRoles)
	out.Tools = slices.Clone(d.Tools)
	if d.CommandSpec != nil {
		cs := *d.CommandSpec
		cs.Args = slices.Clone(d.CommandSpec.Args)
		if len(d.CommandSpec.Env) > 0 {
			cs.Env = make(map[string]string, len(d.CommandSpec.Env))
			for k, v := range d.CommandSpec.Env {
				cs.Env[k] = v
			}
		}
		out.CommandSpec = &cs
	}
	return out
}

// AgentRegistry is a thread-safe data-driven catalog of shipped and workspace
// agent archetypes loaded from agents/*/{agent.json,config.yaml,agent.md}.
type AgentRegistry struct {
	mu        sync.RWMutex
	agentsDir string
	byName    map[string]AgentDescriptor
	ordered   []AgentDescriptor
}

// NewAgentRegistry constructs an empty AgentRegistry bound to agentsDir.
func NewAgentRegistry(agentsDir string) *AgentRegistry {
	return &AgentRegistry{
		agentsDir: strings.TrimSpace(agentsDir),
		byName:    make(map[string]AgentDescriptor),
	}
}

// NewAgentRegistryFromDescriptors constructs an in-memory AgentRegistry for tests.
func NewAgentRegistryFromDescriptors(descs []AgentDescriptor) *AgentRegistry {
	r := NewAgentRegistry("")
	for _, d := range descs {
		norm := normalizeAgentDescriptor(d)
		key := normalizeAgentArchetype(norm.Name)
		if key == "" {
			continue
		}
		r.byName[key] = norm
	}
	r.rebuildOrderedLocked()
	return r
}

// LoadAgentRegistry loads all agent manifests from agentsDir (e.g. <pluginRoot>/agents).
// If agentsDir does not exist, it returns an empty registry and nil error so offline/test
// setups without an agents directory degrade gracefully.
func LoadAgentRegistry(agentsDir string) (*AgentRegistry, error) {
	r := NewAgentRegistry(agentsDir)
	if err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// AgentsDir returns the configured agents root directory.
func (r *AgentRegistry) AgentsDir() string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.agentsDir
}

// Reload re-scans r.agentsDir and atomically swaps the catalog.
func (r *AgentRegistry) Reload() error {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	dir := r.agentsDir
	r.mu.RUnlock()
	if dir == "" {
		return nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			r.mu.Lock()
			r.byName = make(map[string]AgentDescriptor)
			r.ordered = nil
			r.mu.Unlock()
			return nil
		}
		return fmt.Errorf("read agents dir %q: %w", dir, err)
	}

	next := make(map[string]AgentDescriptor, len(entries))
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		desc, ok, pErr := ParseAgentDir(filepath.Join(dir, e.Name()))
		if pErr != nil || !ok {
			continue
		}
		key := normalizeAgentArchetype(desc.Name)
		if key == "" {
			continue
		}
		next[key] = desc
	}

	r.mu.Lock()
	r.byName = next
	r.rebuildOrderedLocked()
	r.mu.Unlock()
	return nil
}

func (r *AgentRegistry) rebuildOrderedLocked() {
	list := make([]AgentDescriptor, 0, len(r.byName))
	for _, d := range r.byName {
		list = append(list, d)
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].Name < list[j].Name
	})
	r.ordered = list
}

// Get looks up an agent descriptor by normalized archetype name.
func (r *AgentRegistry) Get(name string) (AgentDescriptor, bool) {
	if r == nil {
		return AgentDescriptor{}, false
	}
	key := normalizeAgentArchetype(name)
	if key == "" {
		return AgentDescriptor{}, false
	}
	r.mu.RLock()
	d, ok := r.byName[key]
	r.mu.RUnlock()
	if !ok {
		return AgentDescriptor{}, false
	}
	return d.Clone(), true
}

// List returns deep copies of all registered AgentDescriptors sorted by Name.
func (r *AgentRegistry) List() []AgentDescriptor {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]AgentDescriptor, len(r.ordered))
	for i, d := range r.ordered {
		out[i] = d.Clone()
	}
	return out
}

// Len returns the number of registered agents.
func (r *AgentRegistry) Len() int {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.ordered)
}

// ResolveRole resolves the default swarm role for an agent name using the registry
// with deterministic fallback inference.
func (r *AgentRegistry) ResolveRole(agentName string) (string, bool) {
	if d, ok := r.Get(agentName); ok && d.DefaultRole != "" {
		return d.DefaultRole, true
	}
	if inferred := InferDefaultRoleForAgent(agentName, nil); inferred != "" {
		return inferred, false
	}
	return RoleWorker, false
}

// ResolveQuotaClass resolves the canonical quota_class for an agent name.
func (r *AgentRegistry) ResolveQuotaClass(agentName string) (string, bool) {
	if d, ok := r.Get(agentName); ok && d.QuotaClass != "" {
		return d.QuotaClass, true
	}
	return "", false
}

type rawAgentJSON struct {
	Name                    string       `json:"name"`
	Description             string       `json:"description"`
	MainAgent               *bool        `json:"main_agent"`
	Subagent                *bool        `json:"subagent"`
	Hidden                  *bool        `json:"hidden"`
	ProviderName            string       `json:"provider_name"`
	CommandSpec             *CommandSpec `json:"command_spec"`
	Model                   string       `json:"model"`
	QuotaClass              string       `json:"quota_class"`
	CapabilityTags          []string     `json:"capability_tags"`
	DomainRoles             []string     `json:"domain_roles"`
	KickoffTemplate         string       `json:"kickoff_template"`
	DefaultRole             string       `json:"default_role"`
	DefaultPermissionPolicy string       `json:"default_permission_policy"`
	ConfigPath              struct {
		RelativePath string `json:"relativePathToConfig"`
	} `json:"configPath"`
}

type rawAgentConfigYAML struct {
	Model                   string       `yaml:"model"`
	QuotaClass              string       `yaml:"quota_class"`
	CapabilityTags          []string     `yaml:"capability_tags"`
	DomainRoles             []string     `yaml:"domain_roles"`
	KickoffTemplate         string       `yaml:"kickoff_template"`
	DefaultRole             string       `yaml:"default_role"`
	DefaultPermissionPolicy string       `yaml:"default_permission_policy"`
	CommandSpec             *CommandSpec `yaml:"command_spec"`
	AgentConfig             struct {
		Model                   string       `yaml:"model"`
		QuotaClass              string       `yaml:"quota_class"`
		CapabilityTags          []string     `yaml:"capability_tags"`
		DomainRoles             []string     `yaml:"domain_roles"`
		KickoffTemplate         string       `yaml:"kickoff_template"`
		DefaultRole             string       `yaml:"default_role"`
		DefaultPermissionPolicy string       `yaml:"default_permission_policy"`
		CommandSpec             *CommandSpec `yaml:"command_spec"`
		MixinConfig             struct {
			Tools []struct {
				Name    string `yaml:"name"`
				Builtin bool   `yaml:"builtin"`
			} `yaml:"tools"`
		} `yaml:"mixin_config"`
	} `yaml:"agent_config"`
}

type rawAgentMDFrontmatter struct {
	Name                    string       `yaml:"name"`
	Description             string       `yaml:"description"`
	MainAgent               *bool        `yaml:"mainAgent"`
	MainAgentSnake          *bool        `yaml:"main_agent"`
	Subagent                *bool        `yaml:"subagent"`
	Hidden                  *bool        `yaml:"hidden"`
	ProviderName            string       `yaml:"provider_name"`
	ProviderNameCamel       string       `yaml:"providerName"`
	CommandSpec             *CommandSpec `yaml:"command_spec"`
	CommandSpecCamel        *CommandSpec `yaml:"commandSpec"`
	Model                   string       `yaml:"model"`
	QuotaClass              string       `yaml:"quota_class"`
	QuotaClassCamel         string       `yaml:"quotaClass"`
	CapabilityTags          []string     `yaml:"capability_tags"`
	CapabilityTagsCamel     []string     `yaml:"capabilityTags"`
	DomainRoles             []string     `yaml:"domain_roles"`
	DomainRolesCamel        []string     `yaml:"domainRoles"`
	KickoffTemplate         string       `yaml:"kickoff_template"`
	KickoffTemplateCamel    string       `yaml:"kickoffTemplate"`
	DefaultRole             string       `yaml:"default_role"`
	DefaultRoleCamel        string       `yaml:"defaultRole"`
	DefaultPermissionPolicy string       `yaml:"default_permission_policy"`
	DefaultPermissionCamel  string       `yaml:"defaultPermissionPolicy"`
	Tools                   []string     `yaml:"tools"`
	CommandExecutionPolicy  string       `yaml:"commandExecutionPolicy"`
}

// ParseAgentDir parses agents/<name>/{agent.json,config.yaml,agent.md} into one
// normalized AgentDescriptor. Precedence: agent.json > config.yaml > agent.md.
func ParseAgentDir(dirPath string) (AgentDescriptor, bool, error) {
	var desc AgentDescriptor
	desc.Dir = dirPath

	hasAnySource := false
	var cfgRel string

	// 1. Parse agent.md frontmatter first (lowest precedence).
	mdPath := filepath.Join(dirPath, "agent.md")
	if rawMD, err := os.ReadFile(mdPath); err == nil {
		if fm, ok := parseAgentFrontmatter(rawMD); ok {
			hasAnySource = true
			desc.Path = mdPath
			desc.Name = strings.TrimSpace(fm.Name)
			desc.Description = strings.TrimSpace(fm.Description)
			if fm.MainAgent != nil {
				desc.MainAgent = *fm.MainAgent
			} else if fm.MainAgentSnake != nil {
				desc.MainAgent = *fm.MainAgentSnake
			}
			if fm.Subagent != nil {
				desc.Subagent = *fm.Subagent
			}
			if fm.Hidden != nil {
				desc.Hidden = *fm.Hidden
			}
			desc.ProviderName = firstNonEmptyStr(fm.ProviderName, fm.ProviderNameCamel)
			if fm.CommandSpec != nil {
				desc.CommandSpec = fm.CommandSpec
			} else if fm.CommandSpecCamel != nil {
				desc.CommandSpec = fm.CommandSpecCamel
			}
			desc.Model = strings.TrimSpace(fm.Model)
			desc.QuotaClass = firstNonEmptyStr(fm.QuotaClass, fm.QuotaClassCamel)
			desc.CapabilityTags = mergeStringLists(desc.CapabilityTags, fm.CapabilityTags, fm.CapabilityTagsCamel)
			desc.DomainRoles = mergeStringLists(desc.DomainRoles, fm.DomainRoles, fm.DomainRolesCamel)
			desc.KickoffTemplate = firstNonEmptyStr(fm.KickoffTemplate, fm.KickoffTemplateCamel)
			desc.DefaultRole = firstNonEmptyStr(fm.DefaultRole, fm.DefaultRoleCamel)
			desc.DefaultPermissionPolicy = firstNonEmptyStr(fm.DefaultPermissionPolicy, fm.DefaultPermissionCamel)
			desc.Tools = mergeStringLists(desc.Tools, fm.Tools)
		}
	}

	// 2. Parse agent.json (highest precedence for manifest metadata when name is non-empty).
	var aj rawAgentJSON
	hasJSON := false
	manifestPath := filepath.Join(dirPath, "agent.json")
	if rawJSON, err := os.ReadFile(manifestPath); err == nil {
		if err := json.Unmarshal(rawJSON, &aj); err != nil {
			return AgentDescriptor{}, false, fmt.Errorf("parse %s: %w", manifestPath, err)
		}
		if v := strings.TrimSpace(aj.Name); v != "" {
			hasAnySource = true
			hasJSON = true
			desc.Path = manifestPath
			desc.Name = v
			if d := strings.TrimSpace(aj.Description); d != "" {
				desc.Description = d
			}
			if aj.MainAgent != nil {
				desc.MainAgent = *aj.MainAgent
			}
			if aj.Subagent != nil {
				desc.Subagent = *aj.Subagent
			}
			if aj.Hidden != nil {
				desc.Hidden = *aj.Hidden
			}
			if p := strings.TrimSpace(aj.ProviderName); p != "" {
				desc.ProviderName = p
			}
			if aj.CommandSpec != nil {
				desc.CommandSpec = aj.CommandSpec
			}
			cfgRel = strings.TrimSpace(aj.ConfigPath.RelativePath)
		}
	}

	// 3. Parse config.yaml (middle precedence: overrides agent.md, overridden by explicit agent.json).
	if cfgRel == "" {
		cfgRel = "config.yaml"
	}
	cfgPath := filepath.Join(dirPath, cfgRel)
	if rawYAML, err := os.ReadFile(cfgPath); err == nil {
		var cy rawAgentConfigYAML
		if err := yaml.Unmarshal(rawYAML, &cy); err != nil {
			return AgentDescriptor{}, false, fmt.Errorf("parse %s: %w", cfgPath, err)
		}
		hasAnySource = true
		desc.ConfigPath = cfgRel
		if v := firstNonEmptyStr(cy.AgentConfig.Model, cy.Model); v != "" {
			desc.Model = v
		}
		if v := firstNonEmptyStr(cy.AgentConfig.QuotaClass, cy.QuotaClass); v != "" {
			desc.QuotaClass = v
		}
		desc.CapabilityTags = mergeStringLists(desc.CapabilityTags, cy.CapabilityTags, cy.AgentConfig.CapabilityTags)
		desc.DomainRoles = mergeStringLists(desc.DomainRoles, cy.DomainRoles, cy.AgentConfig.DomainRoles)
		if v := firstNonEmptyStr(cy.AgentConfig.KickoffTemplate, cy.KickoffTemplate); v != "" {
			desc.KickoffTemplate = v
		}
		if v := firstNonEmptyStr(cy.AgentConfig.DefaultRole, cy.DefaultRole); v != "" {
			desc.DefaultRole = v
		}
		if v := firstNonEmptyStr(cy.AgentConfig.DefaultPermissionPolicy, cy.DefaultPermissionPolicy); v != "" {
			desc.DefaultPermissionPolicy = v
		}
		if cy.AgentConfig.CommandSpec != nil && desc.CommandSpec == nil {
			desc.CommandSpec = cy.AgentConfig.CommandSpec
		} else if cy.CommandSpec != nil && desc.CommandSpec == nil {
			desc.CommandSpec = cy.CommandSpec
		}
		if len(cy.AgentConfig.MixinConfig.Tools) > 0 {
			yamlTools := make([]string, 0, len(cy.AgentConfig.MixinConfig.Tools))
			for _, t := range cy.AgentConfig.MixinConfig.Tools {
				if tn := strings.TrimSpace(t.Name); tn != "" {
					yamlTools = append(yamlTools, tn)
				}
			}
			if len(yamlTools) > 0 {
				desc.Tools = yamlTools
			}
		}
	}

	// Apply agent.json overrides for optional NC-1 metadata fields so agent.json always wins over config.yaml.
	if hasJSON {
		if v := strings.TrimSpace(aj.Model); v != "" {
			desc.Model = v
		}
		if v := strings.TrimSpace(aj.QuotaClass); v != "" {
			desc.QuotaClass = v
		}
		if len(aj.CapabilityTags) > 0 {
			desc.CapabilityTags = mergeStringLists(desc.CapabilityTags, aj.CapabilityTags)
		}
		if len(aj.DomainRoles) > 0 {
			desc.DomainRoles = mergeStringLists(desc.DomainRoles, aj.DomainRoles)
		}
		if v := strings.TrimSpace(aj.KickoffTemplate); v != "" {
			desc.KickoffTemplate = v
		}
		if v := strings.TrimSpace(aj.DefaultRole); v != "" {
			desc.DefaultRole = v
		}
		if v := strings.TrimSpace(aj.DefaultPermissionPolicy); v != "" {
			desc.DefaultPermissionPolicy = v
		}
		if aj.CommandSpec != nil {
			desc.CommandSpec = aj.CommandSpec
		}
	}

	if !hasAnySource {
		return AgentDescriptor{}, false, nil
	}
	if strings.TrimSpace(desc.Name) == "" {
		desc.Name = filepath.Base(dirPath)
	}
	return normalizeAgentDescriptor(desc), true, nil
}

func parseAgentFrontmatter(raw []byte) (rawAgentMDFrontmatter, bool) {
	s := strings.TrimPrefix(string(raw), "\xef\xbb\xbf")
	s = strings.ReplaceAll(s, "\r\n", "\n")
	if !strings.HasPrefix(s, "---\n") {
		return rawAgentMDFrontmatter{}, false
	}
	rest := s[len("---\n"):]
	endIdx := strings.Index(rest, "\n---\n")
	if endIdx < 0 {
		if strings.HasSuffix(rest, "\n---") {
			endIdx = len(rest) - len("\n---")
		} else {
			return rawAgentMDFrontmatter{}, false
		}
	}
	var fm rawAgentMDFrontmatter
	if err := yaml.Unmarshal([]byte(rest[:endIdx]), &fm); err != nil {
		return rawAgentMDFrontmatter{}, false
	}
	if strings.TrimSpace(fm.Name) == "" {
		return rawAgentMDFrontmatter{}, false
	}
	return fm, true
}

func normalizeAgentDescriptor(d AgentDescriptor) AgentDescriptor {
	d.Name = strings.TrimSpace(d.Name)
	d.Description = strings.TrimSpace(d.Description)
	d.ProviderName = strings.TrimSpace(d.ProviderName)
	d.Model = strings.TrimSpace(d.Model)
	d.KickoffTemplate = strings.TrimSpace(d.KickoffTemplate)
	d.CapabilityTags = normalizeCapabilityTags(d.CapabilityTags)
	d.DomainRoles = normalizeCapabilityTags(d.DomainRoles)
	d.Tools = dedupePreserveStrings(d.Tools)

	if d.CommandSpec != nil && d.CommandSpec.EffectiveCommand() == "" {
		d.CommandSpec = nil
	}
	if d.CommandSpec != nil {
		d.Style = "executable"
	} else if d.MainAgent {
		d.Style = "main"
	} else {
		d.Style = "subagent"
	}

	if len(d.Tools) > 0 {
		d.ReadOnly = !hasMutatingTool(d.Tools)
	}

	// Normalize DefaultRole; infer deterministically if omitted or invalid.
	role := strings.ToLower(strings.TrimSpace(d.DefaultRole))
	if !IsValidMemberRole(role) {
		role = InferDefaultRoleForAgent(d.Name, d.Tools)
	}
	d.DefaultRole = role

	// Normalize explicit DefaultPermissionPolicy if declared (never force a policy
	// if omitted so swarm-level permission_policy inheritance remains intact).
	if pol := strings.ToLower(strings.TrimSpace(d.DefaultPermissionPolicy)); pol != "" {
		switch pol {
		case schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyStrict:
			d.DefaultPermissionPolicy = pol
		default:
			d.DefaultPermissionPolicy = ""
		}
	}

	// Normalize QuotaClass; infer deterministically when omitted.
	qc := NormalizeQuotaClass(d.QuotaClass)
	if qc == "" {
		qc = InferQuotaClassForAgent(d)
	}
	d.QuotaClass = qc
	return d
}

func hasMutatingTool(tools []string) bool {
	for _, t := range tools {
		switch strings.ToLower(strings.TrimSpace(t)) {
		case "write_file", "edit_file", "run_command":
			return true
		}
	}
	return false
}

// InferDefaultRoleForAgent maps an agent archetype name (and optional tool list)
// to its canonical default swarm role when default_role is omitted in metadata.
func InferDefaultRoleForAgent(agentName string, tools []string) string {
	ag := normalizeAgentArchetype(agentName)
	switch {
	case ag == "":
		return RoleWorker
	case ag == "dag-coordinator" || strings.Contains(ag, "coordinator"):
		return RoleCoordinator
	case ag == "nexum-verifier" || ag == "red-team-auditor" ||
		strings.Contains(ag, "verifier") || strings.Contains(ag, "witness") ||
		strings.Contains(ag, "auditor") || strings.Contains(ag, "mediator") ||
		strings.Contains(ag, "councilor") || strings.Contains(ag, "guardian"):
		return RoleVerifier
	case strings.Contains(ag, "planner"):
		return RolePlanner
	case strings.Contains(ag, "broker") || strings.Contains(ag, "arbiter") ||
		strings.Contains(ag, "renegotiator") || strings.Contains(ag, "auction") ||
		strings.Contains(ag, "dispatcher"):
		return RoleBroker
	case strings.Contains(ag, "healer") || strings.Contains(ag, "salvager") || strings.Contains(ag, "liveness"):
		return RoleHealer
	case ag == "accord-stage-architect" || strings.Contains(ag, "accord-compiler") || strings.Contains(ag, "accord_compiler"):
		return RoleAccordCompiler
	case strings.Contains(ag, "actuator") || strings.Contains(ag, "actuation") || strings.Contains(ag, "sandbox-hw"):
		return RoleActuator
	case strings.Contains(ag, "operator") || strings.Contains(ag, "pacer") ||
		strings.Contains(ag, "treasurer") || strings.Contains(ag, "merge-train") ||
		strings.Contains(ag, "conductor") || strings.Contains(ag, "refactorer") ||
		strings.Contains(ag, "sentinel"):
		return RoleOperator
	case strings.Contains(ag, "incident") || strings.Contains(ag, "responder"):
		return RoleWorker
	default:
		_ = tools
		return RoleWorker
	}
}

// InferQuotaClassForAgent derives a canonical quota_class from an AgentDescriptor's
// command_spec, role, and declared model when quota_class is not explicitly set.
func InferQuotaClassForAgent(d AgentDescriptor) string {
	if d.CommandSpec != nil && d.CommandSpec.EffectiveCommand() != "" {
		return QuotaClassZeroToken
	}
	modelTrim := strings.TrimSpace(d.Model)
	if d.DefaultRole == RoleVerifier {
		// Fast/lite witnesses pinned to Flash Lite keep their lower tier
		// only if explicitly declared via quota_class; otherwise verifiers default to verifier class.
		if modelTrim != "" && InferModelCostRank(modelTrim, modelTrim, modelTrim) == 1 {
			return QuotaClassTrivial
		}
		return QuotaClassVerifier
	}
	if modelTrim != "" {
		switch InferModelCostRank(modelTrim, modelTrim, modelTrim) {
		case 1:
			return QuotaClassTrivial
		case 2:
			return QuotaClassStandard
		case 3:
			return QuotaClassComplex
		case 4:
			return QuotaClassCritical
		}
	}
	switch d.DefaultRole {
	case RoleBroker, RoleHealer, RoleOperator, RoleActuator:
		return QuotaClassStandard
	case RoleAccordCompiler:
		return QuotaClassComplex
	default:
		return QuotaClassWorker
	}
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func mergeStringLists(lists ...[]string) []string {
	var out []string
	for _, list := range lists {
		for _, item := range list {
			s := strings.TrimSpace(item)
			if s != "" && !slices.Contains(out, s) {
				out = append(out, s)
			}
		}
	}
	return out
}

func dedupePreserveStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, 0, len(in))
	for _, item := range in {
		s := strings.TrimSpace(item)
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
