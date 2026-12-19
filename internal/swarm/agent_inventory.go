package swarm

import (
	"cmp"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// AgentProfile is display metadata. It deliberately contains no commands,
// prompts, local paths or authority fields from the runtime descriptor.
type AgentProfile struct {
	ID              string   `json:"id"`
	Label           string   `json:"label"`
	Role            string   `json:"role"`
	Status          string   `json:"status"`
	Purpose         string   `json:"purpose"`
	Limits          string   `json:"limits"`
	Fallback        string   `json:"fallback,omitempty"`
	ManualReason    string   `json:"manual_reason,omitempty"`
	SourceVersion   string   `json:"source_version"`
	HostFile        string   `json:"host_file"`
	Default         bool     `json:"default"`
	Present         bool     `json:"present"`
	Available       bool     `json:"available"`
	Trusted         bool     `json:"trusted"`
	SignedExtension bool     `json:"signed_extension"`
	Executable      bool     `json:"executable"`
	QuotaClass      string   `json:"quota_class,omitempty"`
	ReadOnly        bool     `json:"read_only"`
	CapabilityTags  []string `json:"capability_tags,omitempty"`
	Signals         []string `json:"signals,omitempty"`
	Exclusions      []string `json:"exclusions,omitempty"`
}

//go:generate go test . -run ^TestAgentInventoryMatchesPackages -args -update-agent-inventory
//go:embed agent_inventory.json
var inventoryJSON []byte

var inventoryDigest = sha256.Sum256(inventoryJSON)

func AgentInventoryVersion() string {
	return "v1-" + hex.EncodeToString(inventoryDigest[:8])
}

// Inventory returns a stable snapshot for discovery. Only Get and List
// supply descriptors to enrollment and execution.
func (r *AgentRegistry) Inventory() []AgentProfile {
	out := slices.Clone(r.inventoryView())
	for i := range out {
		p := &out[i]
		p.Signals = slices.Clone(p.Signals)
		p.Exclusions = slices.Clone(p.Exclusions)
		p.CapabilityTags = slices.Clone(p.CapabilityTags)
	}
	return out
}

// Reload replaces the snapshot atomically. Internal readers keep the old,
// immutable slice without holding a lock during matching.
func (r *AgentRegistry) inventoryView() []AgentProfile {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.inventory
}

// ExtensionWitnessAutoAllowed reports whether a signed extension witness (such
// as zero-token-gate-witness) is backed by a valid extensions.lock.json pin,
// bound extension descriptor, and available binary on disk.
func (r *AgentRegistry) ExtensionWitnessAutoAllowed(id string) bool {
	if r == nil {
		return false
	}
	key := normalizeAgentArchetype(id)
	d, ok := r.Get(key)
	if !ok || !d.ExtensionHelper || !d.ExtensionWitness || d.ExtensionSHA256 == "" {
		return false
	}
	for _, p := range r.inventoryView() {
		if p.ID == key {
			return p.SignedExtension && p.Present && p.Trusted && p.Available
		}
	}
	return false
}

// BuiltinExecutableAvailable reports whether a non-extension executable worker
// (such as brokered-verify-worker) is present, trusted, and available on disk.
func (r *AgentRegistry) BuiltinExecutableAvailable(id string) bool {
	if r == nil {
		return false
	}
	key := normalizeAgentArchetype(id)
	d, ok := r.Get(key)
	if !ok || d.CommandSpec == nil || d.ExtensionHelper {
		return false
	}
	for _, p := range r.inventoryView() {
		if p.ID == key {
			return p.Executable && !p.SignedExtension && p.Present && p.Trusted && p.Available
		}
	}
	return false
}

type agentSourcePin struct{ version, digest string }

// The index ties display labels to canonical source and host renderings.
// A matching flat file never becomes an AgentDescriptor or binds an extension.
type packagedAgent struct {
	AgentProfile
	Canonical string   `json:"canonical"`
	TOML      string   `json:"toml,omitempty"`
	Markdown  []string `json:"markdown,omitempty"`
}

var packagedAgents = func() []packagedAgent {
	var records []packagedAgent
	if err := json.Unmarshal(inventoryJSON, &records); err != nil {
		panic(err)
	}
	return records
}()

func buildAgentInventory(dir string, descriptors map[string]AgentDescriptor, flat map[string]string, pins map[string]agentSourcePin) []AgentProfile {
	profiles := make(map[string]AgentProfile, len(packagedAgents))
	suffix := ""
	for _, name := range flat {
		if strings.HasSuffix(name, ".toml") {
			suffix = ".toml"
			break
		}
		suffix = ".md"
	}
	root := filepath.Dir(dir)
	for _, packaged := range packagedAgents {
		p := packaged.AgentProfile
		d, loaded := descriptors[p.ID]
		file := flat[p.ID]
		switch {
		case dir == "":
			// A registry supplied in memory has no host files to inspect.
			if !loaded {
				continue
			}
			p.Present, p.Trusted = true, !p.SignedExtension && !p.Executable
			p.ReadOnly, p.Role, p.CapabilityTags, p.QuotaClass = d.ReadOnly, d.DefaultRole, d.CapabilityTags, d.QuotaClass
		case loaded:
			rel, err := filepath.Rel(root, d.Path)
			if err == nil && filepath.IsLocal(rel) {
				p.HostFile = filepath.ToSlash(rel)
			}
			digest := agentFileHash(d.Path)
			p.Present = digest != ""
			p.Trusted = digest == packaged.Canonical && filepath.Base(d.Dir) == p.ID &&
				d.ConfigPath == "" && d.DefaultRole == p.Role && d.ReadOnly == p.ReadOnly &&
				d.QuotaClass == p.QuotaClass && slices.Equal(d.CapabilityTags, p.CapabilityTags) &&
				p.Executable == (d.CommandSpec != nil)
			if p.Executable {
				// A second source can override fields not covered by the JSON hash.
				if _, err := os.Lstat(filepath.Join(d.Dir, "agent.md")); !os.IsNotExist(err) {
					p.Trusted = false
				}
			}
		case file != "":
			p.HostFile = "agents/" + file
			digest := agentFileHash(filepath.Join(dir, file))
			p.Present = digest != ""
			p.Trusted = p.Present && ((file == p.ID+".md" && slices.Contains(packaged.Markdown, digest)) ||
				(file == p.ID+".toml" && digest == packaged.TOML))
		case suffix != "" && !p.Executable:
			p.HostFile = "agents/" + p.ID + suffix
		}
		if pin := pins[p.ID]; p.SignedExtension && (pin.version != p.SourceVersion || pin.digest != packaged.Canonical) {
			p.Trusted = false
		}
		p.Available = p.Present && p.Trusted && (!p.Executable || agentCommandPresent(root, d))
		profiles[p.ID] = p
	}
	for id, d := range descriptors {
		if _, listed := profiles[id]; listed {
			continue
		}
		p := AgentProfile{
			ID: id, Label: id, Role: d.DefaultRole, Status: "custom",
			SourceVersion: "local", ReadOnly: d.ReadOnly, CapabilityTags: d.CapabilityTags, QuotaClass: d.QuotaClass,
			Executable: d.CommandSpec != nil, Present: true,
			ManualReason: "Select this locally registered profile by its exact identifier.",
		}
		// Existing custom descriptors remain nameable. An unknown executable
		// cannot use display metadata to bypass the runtime launch contract.
		p.Trusted = !p.Executable || d.ExtensionHelper
		p.Available = p.Trusted && (!p.Executable || agentCommandPresent(root, d))
		profiles[id] = p
	}
	for id, file := range flat {
		if _, listed := profiles[id]; listed {
			continue
		}
		if agentFileHash(filepath.Join(dir, file)) == "" {
			continue
		}
		profiles[id] = AgentProfile{ID: id, Label: id, Status: "custom", SourceVersion: "local",
			Role: InferDefaultRoleForAgent(id, nil), HostFile: "agents/" + file, Present: true,
			ManualReason: "This host prompt has no registered profile. Select it in the host."}
	}
	out := make([]AgentProfile, 0, len(profiles))
	for _, p := range profiles {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b AgentProfile) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

func agentCommandPresent(root string, d AgentDescriptor) bool {
	member := &MemberRecord{Name: d.Name, Agent: d.Name, Role: d.DefaultRole, Transport: TransportExec}
	launch, err := executableLaunchSpec(member, &d, "")
	if err != nil {
		return false
	}
	path := filepath.Join(root, launch.Command)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Mode().Perm()&0111 == 0 {
		return false
	}
	return !d.ExtensionHelper || agentFileHash(path) == d.ExtensionSHA256
}

func agentFileHash(path string) string {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > 128<<20 {
		return ""
	}
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	h := sha256.New()
	if n, err := io.Copy(h, io.LimitReader(f, info.Size()+1)); err != nil || n != info.Size() {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}
