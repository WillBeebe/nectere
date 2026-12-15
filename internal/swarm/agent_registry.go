package swarm

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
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
	return firstNonEmptyStr(c.Command, c.Binary)
}

// AgentDescriptor is the data-driven metadata record parsed from agents/<name>/{agent.json,config.yaml,agent.md}.
type AgentDescriptor struct {
	// Set by the trusted package loader only. Profiles cannot grant themselves review authority.
	ExtensionHelper         bool         `json:"-" yaml:"-"`
	ExtensionWitness        bool         `json:"-" yaml:"-"`
	ExtensionSHA256         string       `json:"-" yaml:"-"`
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
		cs.Env = maps.Clone(d.CommandSpec.Env)
		out.CommandSpec = &cs
	}
	return out
}

// AgentRegistry is a thread-safe catalog of shipped and workspace agent archetypes.
type AgentRegistry struct {
	mu        sync.RWMutex
	agentsDir string
	byName    map[string]AgentDescriptor
	ordered   []AgentDescriptor
	inventory []AgentProfile
}

// NewAgentRegistry constructs an empty AgentRegistry bound to agentsDir.
func NewAgentRegistry(agentsDir string) *AgentRegistry {
	return &AgentRegistry{agentsDir: strings.TrimSpace(agentsDir), byName: make(map[string]AgentDescriptor)}
}

// NewAgentRegistryFromDescriptors constructs an in-memory AgentRegistry for tests.
func NewAgentRegistryFromDescriptors(descs []AgentDescriptor) *AgentRegistry {
	r := NewAgentRegistry("")
	for _, d := range descs {
		norm := normalizeAgentDescriptor(d)
		if key := normalizeAgentArchetype(norm.Name); key != "" {
			r.byName[key] = norm
		}
	}
	r.rebuildOrderedLocked()
	r.inventory = buildAgentInventory("", r.byName, nil, nil)
	return r
}

// LoadAgentRegistry loads all agent manifests from agentsDir (degrading cleanly if absent).
func LoadAgentRegistry(agentsDir string) (*AgentRegistry, error) {
	r := NewAgentRegistry(agentsDir)
	return r, r.Reload()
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
	next := make(map[string]AgentDescriptor)
	flat := make(map[string]string)
	roots := []string{dir}
	if filepath.Base(dir) == "agents" {
		roots = append(roots, filepath.Join(filepath.Dir(dir), "sidecars", "dag_runner", "executable-agents"))
	}
	for _, root := range roots {
		entries, err := os.ReadDir(root)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read agents dir %q: %w", root, err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".") {
				continue
			}
			if !e.IsDir() {
				ext := filepath.Ext(e.Name())
				if root == dir && (ext == ".toml" || ext == ".md") {
					key := normalizeAgentArchetype(strings.TrimSuffix(e.Name(), ext))
					if flat[key] != "" || next[key].Name != "" {
						return fmt.Errorf("duplicate agent profile %q", key)
					}
					flat[key] = e.Name()
				}
				continue
			}
			desc, found, err := ParseAgentDir(filepath.Join(root, e.Name()))
			if err != nil || !found {
				if root != dir {
					return fmt.Errorf("invalid packaged executable descriptor %q", e.Name())
				}
				continue
			}
			key := normalizeAgentArchetype(desc.Name)
			if key != "" {
				if root != dir && (desc.CommandSpec == nil || next[key].Name != "") {
					return fmt.Errorf("invalid or duplicate executable descriptor %q", key)
				}
				if next[key].Name != "" || flat[key] != "" {
					return fmt.Errorf("duplicate agent profile %q", key)
				}
				next[key] = desc
			}
		}
	}
	pins := make(map[string]agentSourcePin)
	if filepath.Base(dir) == "agents" {
		if err := bindInstalledExtensions(filepath.Dir(dir), next, pins); err != nil {
			return fmt.Errorf("verify extension metadata: %w", err)
		}
	}
	inventory := buildAgentInventory(dir, next, flat, pins)
	r.mu.Lock()
	r.inventory = inventory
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
	slices.SortFunc(list, func(a, b AgentDescriptor) int { return cmp.Compare(a.Name, b.Name) })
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

// ResolveRole resolves the default swarm role for an agent name using the registry or fallback inference.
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

type rawAgentCore struct {
	Name                    string       `json:"name" yaml:"name"`
	Description             string       `json:"description" yaml:"description"`
	MainAgent               *bool        `json:"main_agent" yaml:"main_agent"`
	Subagent                *bool        `json:"subagent" yaml:"subagent"`
	Hidden                  *bool        `json:"hidden" yaml:"hidden"`
	ProviderName            string       `json:"provider_name" yaml:"provider_name"`
	CommandSpec             *CommandSpec `json:"command_spec" yaml:"command_spec"`
	Model                   string       `json:"model" yaml:"model"`
	QuotaClass              string       `json:"quota_class" yaml:"quota_class"`
	CapabilityTags          []string     `json:"capability_tags" yaml:"capability_tags"`
	DomainRoles             []string     `json:"domain_roles" yaml:"domain_roles"`
	KickoffTemplate         string       `json:"kickoff_template" yaml:"kickoff_template"`
	DefaultRole             string       `json:"default_role" yaml:"default_role"`
	DefaultPermissionPolicy string       `json:"default_permission_policy" yaml:"default_permission_policy"`
}

type rawAgentJSON struct {
	rawAgentCore `json:",inline"`
	ConfigPath   struct {
		RelativePath string `json:"relativePathToConfig"`
	} `json:"configPath"`
}

type rawAgentConfigYAML struct {
	rawAgentCore `yaml:",inline"`
	AgentConfig  struct {
		rawAgentCore `yaml:",inline"`
		MixinConfig  struct {
			Tools []struct {
				Name string `yaml:"name"`
			} `yaml:"tools"`
		} `yaml:"mixin_config"`
	} `yaml:"agent_config"`
}

type rawAgentMDFrontmatter struct {
	rawAgentCore           `yaml:",inline"`
	MainAgentCamel         *bool        `yaml:"mainAgent"`
	ProviderNameCamel      string       `yaml:"providerName"`
	CommandSpecCamel       *CommandSpec `yaml:"commandSpec"`
	QuotaClassCamel        string       `yaml:"quotaClass"`
	CapabilityTagsCamel    []string     `yaml:"capabilityTags"`
	DomainRolesCamel       []string     `yaml:"domainRoles"`
	KickoffTemplateCamel   string       `yaml:"kickoffTemplate"`
	DefaultRoleCamel       string       `yaml:"defaultRole"`
	DefaultPermissionCamel string       `yaml:"defaultPermissionPolicy"`
	Tools                  []string     `yaml:"tools"`
}

func (c *rawAgentCore) applyTo(desc *AgentDescriptor, overrideCmd bool) {
	for _, s := range []struct {
		dst *string
		val string
	}{
		{&desc.Name, c.Name},
		{&desc.Description, c.Description},
		{&desc.ProviderName, c.ProviderName},
		{&desc.Model, c.Model},
		{&desc.QuotaClass, c.QuotaClass},
		{&desc.KickoffTemplate, c.KickoffTemplate},
		{&desc.DefaultRole, c.DefaultRole},
		{&desc.DefaultPermissionPolicy, c.DefaultPermissionPolicy},
	} {
		if v := strings.TrimSpace(s.val); v != "" {
			*s.dst = v
		}
	}
	for _, b := range []struct {
		dst *bool
		val *bool
	}{
		{&desc.MainAgent, c.MainAgent},
		{&desc.Subagent, c.Subagent},
		{&desc.Hidden, c.Hidden},
	} {
		if b.val != nil {
			*b.dst = *b.val
		}
	}
	if c.CommandSpec != nil && (overrideCmd || desc.CommandSpec == nil) {
		desc.CommandSpec = c.CommandSpec
	}
	desc.CapabilityTags = mergeStringLists(desc.CapabilityTags, c.CapabilityTags)
	desc.DomainRoles = mergeStringLists(desc.DomainRoles, c.DomainRoles)
}

func firstPtr[T any](vals ...*T) *T {
	for _, v := range vals {
		if v != nil {
			return v
		}
	}
	return nil
}

// ParseAgentDir parses agents/<name>/{agent.json,config.yaml,agent.md} into one
// normalized AgentDescriptor. Precedence: agent.json > config.yaml > agent.md.
func ParseAgentDir(dirPath string) (AgentDescriptor, bool, error) {
	desc := AgentDescriptor{Dir: dirPath}
	hasAnySource := false

	// 1. agent.md frontmatter (lowest precedence).
	mdPath := filepath.Join(dirPath, "agent.md")
	if rawMD, err := os.ReadFile(mdPath); err == nil {
		if fm, ok := parseAgentFrontmatter(rawMD); ok {
			hasAnySource = true
			desc.Path = mdPath
			core := fm.rawAgentCore
			core.MainAgent = firstPtr(fm.MainAgentCamel, fm.MainAgent)
			core.ProviderName = firstNonEmptyStr(fm.ProviderName, fm.ProviderNameCamel)
			core.CommandSpec = firstPtr(fm.CommandSpec, fm.CommandSpecCamel)
			core.QuotaClass = firstNonEmptyStr(fm.QuotaClass, fm.QuotaClassCamel)
			core.CapabilityTags = mergeStringLists(fm.CapabilityTags, fm.CapabilityTagsCamel)
			core.DomainRoles = mergeStringLists(fm.DomainRoles, fm.DomainRolesCamel)
			core.KickoffTemplate = firstNonEmptyStr(fm.KickoffTemplate, fm.KickoffTemplateCamel)
			core.DefaultRole = firstNonEmptyStr(fm.DefaultRole, fm.DefaultRoleCamel)
			core.DefaultPermissionPolicy = firstNonEmptyStr(fm.DefaultPermissionPolicy, fm.DefaultPermissionCamel)
			core.applyTo(&desc, true)
			desc.Tools = mergeStringLists(desc.Tools, fm.Tools)
		}
	}

	// 2. agent.json (resolve ConfigPath before config.yaml; applied last for highest precedence).
	var aj rawAgentJSON
	hasJSON := false
	cfgRel := "config.yaml"
	manifestPath := filepath.Join(dirPath, "agent.json")
	if rawJSON, err := os.ReadFile(manifestPath); err == nil {
		if err := json.Unmarshal(rawJSON, &aj); err != nil {
			return AgentDescriptor{}, false, fmt.Errorf("parse %s: %w", manifestPath, err)
		}
		if strings.TrimSpace(aj.Name) != "" {
			hasAnySource, hasJSON = true, true
			if rel := strings.TrimSpace(aj.ConfigPath.RelativePath); rel != "" {
				cfgRel = rel
			}
		}
	}

	// 3. config.yaml (middle precedence).
	cfgPath := filepath.Join(dirPath, cfgRel)
	if rawYAML, err := os.ReadFile(cfgPath); err == nil {
		var cy rawAgentConfigYAML
		if err := yaml.Unmarshal(rawYAML, &cy); err != nil {
			return AgentDescriptor{}, false, fmt.Errorf("parse %s: %w", cfgPath, err)
		}
		hasAnySource = true
		desc.ConfigPath = cfgRel
		yamlLayer := rawAgentCore{
			Model:                   firstNonEmptyStr(cy.AgentConfig.Model, cy.Model),
			QuotaClass:              firstNonEmptyStr(cy.AgentConfig.QuotaClass, cy.QuotaClass),
			CapabilityTags:          mergeStringLists(cy.CapabilityTags, cy.AgentConfig.CapabilityTags),
			DomainRoles:             mergeStringLists(cy.DomainRoles, cy.AgentConfig.DomainRoles),
			KickoffTemplate:         firstNonEmptyStr(cy.AgentConfig.KickoffTemplate, cy.KickoffTemplate),
			DefaultRole:             firstNonEmptyStr(cy.AgentConfig.DefaultRole, cy.DefaultRole),
			DefaultPermissionPolicy: firstNonEmptyStr(cy.AgentConfig.DefaultPermissionPolicy, cy.DefaultPermissionPolicy),
			CommandSpec:             firstPtr(cy.AgentConfig.CommandSpec, cy.CommandSpec),
		}
		yamlLayer.applyTo(&desc, false)
		if tools := cy.AgentConfig.MixinConfig.Tools; len(tools) > 0 {
			var yamlTools []string
			for _, t := range tools {
				if tn := strings.TrimSpace(t.Name); tn != "" {
					yamlTools = append(yamlTools, tn)
				}
			}
			if len(yamlTools) > 0 {
				desc.Tools = yamlTools
			}
		}
	}

	// 4. agent.json overrides (highest precedence).
	if hasJSON {
		desc.Path = manifestPath
		aj.rawAgentCore.applyTo(&desc, true)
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
	s := strings.ReplaceAll(strings.TrimPrefix(string(raw), "\xef\xbb\xbf"), "\r\n", "\n")
	if !strings.HasPrefix(s, "---\n") {
		return rawAgentMDFrontmatter{}, false
	}
	rest := s[len("---\n"):]
	endIdx := strings.Index(rest, "\n---\n")
	if endIdx < 0 {
		if !strings.HasSuffix(rest, "\n---") {
			return rawAgentMDFrontmatter{}, false
		}
		endIdx = len(rest) - len("\n---")
	}
	var fm rawAgentMDFrontmatter
	if err := yaml.Unmarshal([]byte(rest[:endIdx]), &fm); err != nil || strings.TrimSpace(fm.Name) == "" {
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
	d.Tools = mergeStringLists(d.Tools)

	if d.CommandSpec != nil && d.CommandSpec.EffectiveCommand() == "" {
		d.CommandSpec = nil
	}
	switch {
	case d.CommandSpec != nil:
		d.Style = "executable"
	case d.MainAgent:
		d.Style = "main"
	default:
		d.Style = "subagent"
	}
	if len(d.Tools) > 0 {
		d.ReadOnly = !hasMutatingTool(d.Tools)
	}
	role := strings.ToLower(strings.TrimSpace(d.DefaultRole))
	if !IsValidMemberRole(role) {
		role = InferDefaultRoleForAgent(d.Name, d.Tools)
	}
	d.DefaultRole = role
	if pol := strings.ToLower(strings.TrimSpace(d.DefaultPermissionPolicy)); pol != "" {
		switch pol {
		case schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyStrict:
			d.DefaultPermissionPolicy = pol
		default:
			d.DefaultPermissionPolicy = ""
		}
	}
	if qc := NormalizeQuotaClass(d.QuotaClass); qc != "" {
		d.QuotaClass = qc
	} else {
		d.QuotaClass = InferQuotaClassForAgent(d)
	}
	return d
}

func hasMutatingTool(tools []string) bool {
	return slices.ContainsFunc(tools, func(t string) bool {
		switch strings.ToLower(strings.TrimSpace(t)) {
		case "write_file", "edit_file", "run_command":
			return true
		}
		return false
	})
}

// InferDefaultRoleForAgent maps an agent archetype name to its canonical default swarm role.
func InferDefaultRoleForAgent(agentName string, _ []string) string {
	ag := normalizeAgentArchetype(agentName)
	if ag == "" {
		return RoleWorker
	}
	containsAny := func(subs ...string) bool {
		return slices.ContainsFunc(subs, func(sub string) bool { return strings.Contains(ag, sub) })
	}
	switch {
	case ag == "dag-coordinator" || containsAny("coordinator"):
		return RoleCoordinator
	case ag == "nexum-verifier" || ag == "red-team-auditor" || containsAny("verifier", "witness", "auditor", "mediator", "councilor", "guardian"):
		return RoleVerifier
	case containsAny("planner"):
		return RolePlanner
	case ag == "brokered-verify-worker" || containsAny("verify-worker"):
		return RoleWorker
	case containsAny("broker", "arbiter", "renegotiator", "auction", "dispatcher"):
		return RoleBroker
	case containsAny("healer", "salvager", "liveness"):
		return RoleHealer
	case ag == "accord-stage-architect" || containsAny("accord-compiler", "accord_compiler"):
		return RoleAccordCompiler
	case containsAny("actuator", "actuation", "sandbox-hw"):
		return RoleActuator
	case containsAny("operator", "pacer", "treasurer", "merge-train", "conductor", "refactorer", "sentinel", "steering", "authority", "custodian"):
		return RoleOperator
	default:
		return RoleWorker
	}
}

// InferQuotaClassForAgent derives a canonical quota_class from an AgentDescriptor.
func InferQuotaClassForAgent(d AgentDescriptor) string {
	if d.CommandSpec != nil && d.CommandSpec.EffectiveCommand() != "" {
		return QuotaClassZeroToken
	}
	modelTrim := strings.TrimSpace(d.Model)
	if d.DefaultRole == RoleVerifier {
		if modelTrim != "" && InferModelCostRank(modelTrim, modelTrim, modelTrim) == 1 {
			return QuotaClassTrivial
		}
		return QuotaClassVerifier
	}
	if modelTrim != "" {
		if _, _, _, rank, ok := CanonicalModelSpec(modelTrim); ok {
			switch rank {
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
		switch strings.ToUpper(modelTrim) {
		case "MODEL_GEMINI_FLASH_LITE":
			return QuotaClassTrivial
		case "MODEL_GEMINI_FLASH", "MODEL_GEMINI_FLASH_NEXT":
			return QuotaClassStandard
		case "MODEL_GEMINI_PRO", "MODEL_GEMINI_PRO_HIGH":
			return QuotaClassComplex
		case "MODEL_GEMINI_PRO_MAX", "MODEL_GEMINI_PRO_NEXT", "MODEL_GEMINI_PRO_ORCHESTRATOR":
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
			if s := strings.TrimSpace(item); s != "" && !slices.Contains(out, s) {
				out = append(out, s)
			}
		}
	}
	return out
}
