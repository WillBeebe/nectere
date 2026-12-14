// Package extension verifies signed extension packages without starting any code.
package extension

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/release"
	// Include the linked module version even in standalone package tests.
	_ "github.com/WillBeebe/nexum/v3/nex"
)

const (
	ManifestName   = "nectere-extension.json"
	Witness        = "verifier/witness"
	Helper         = "zero-token-helper"
	Agent          = "agent"
	Pipeline       = "pipeline-component"
	Skill          = "skill"
	manifestDomain = "nectere/extension-manifest/v1\x00"
	indexDomain    = "nectere/extension-index/v1\x00"
	maxFile        = 64 << 20
)

type Range struct {
	Min string `json:"min"`
	Max string `json:"max_exclusive"`
}
type File struct {
	Path   string `json:"path"`
	Target string `json:"target,omitempty"`
	SHA256 string `json:"sha256"`
}
type Manifest struct {
	Schema       int      `json:"schema"`
	Name         string   `json:"name"`
	Version      string   `json:"version"`
	Revision     string   `json:"revision"`
	Nectere      Range    `json:"nectere"`
	Nexum        Range    `json:"nexum"`
	Capabilities []string `json:"capabilities"`
	Entry        string   `json:"entry"`
	Protocol     int      `json:"protocol,omitempty"`
	Files        []File   `json:"files"`
	Signature    string   `json:"signature,omitempty"`
}
type Entry struct {
	Name     string `json:"name"`
	Version  string `json:"version"`
	Manifest string `json:"manifest_sha256"`
	Witness  bool   `json:"witness,omitempty"`
}
type Index struct {
	Schema    int     `json:"schema"`
	Sequence  uint64  `json:"sequence"`
	Packages  []Entry `json:"packages"`
	Signature string  `json:"signature,omitempty"`
}
type Lock struct {
	Index    string  `json:"index_sha256"`
	Packages []Entry `json:"packages"`
}

var (
	slug       = regexp.MustCompile("^[a-z][a-z0-9-]{0,62}$")
	sha        = regexp.MustCompile("^[a-f0-9]{64}$")
	revision   = regexp.MustCompile("^[a-f0-9]{40}$")
	version    = regexp.MustCompile("^(0|[1-9][0-9]*)[.](0|[1-9][0-9]*)[.](0|[1-9][0-9]*)(-[0-9A-Za-z.-]+)?([+][0-9A-Za-z.-]+)?$")
	target     = regexp.MustCompile("^(linux|darwin)/(amd64|arm64)$")
	executable = regexp.MustCompile("^bin/nectere-[a-z0-9-]+$")
)

func Target() string                 { return runtime.GOOS + "/" + runtime.GOARCH }
func (m Manifest) Has(c string) bool { return slices.Contains(m.Capabilities, c) }
func (m Manifest) Binary(platform string) File {
	for _, f := range m.Files {
		if f.Target != "" && f.Target == platform {
			return f
		}
	}
	return File{}
}
func (f File) Source() string {
	if f.Target != "" {
		return "targets/" + f.Target + "/" + f.Path
	}
	return f.Path
}
func Digest(b []byte) string { return fmt.Sprintf("%x", sha256.Sum256(b)) }
func canonical(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
func Format(v any) []byte { b, _ := json.MarshalIndent(v, "", "  "); return append(b, '\n') }

// Re-encoding typed structs rejects unknown, duplicate or differently cased
// keys and ambiguous encodings. Whitespace outside strings is immaterial.
func decode(data []byte, v any) error {
	if err := json.Unmarshal(data, v); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, data); err != nil {
		return err
	}
	if !bytes.Equal(buf.Bytes(), canonical(v)) {
		return errors.New("noncanonical JSON: check fields, duplicates and key order")
	}
	return nil
}
func sign(domain string, v any, k ed25519.PrivateKey) string {
	return hex.EncodeToString(ed25519.Sign(k, append([]byte(domain), canonical(v)...)))
}
func verify(domain string, v any, sig string, k ed25519.PublicKey) error {
	b, err := hex.DecodeString(sig)
	if err != nil || sig != strings.ToLower(sig) || len(k) != ed25519.PublicKeySize || !ed25519.Verify(k, append([]byte(domain), canonical(v)...), b) {
		return fmt.Errorf("invalid or missing %s signature", strings.TrimSuffix(domain, "\x00"))
	}
	return nil
}
func Trust() ed25519.PublicKey {
	k, err := release.ParsePublicKey(PublicKey)
	if err != nil {
		panic(err)
	}
	return k
}
func (r Range) check(v string) error {
	lo, a := release.CompareVersions(v, r.Min)
	hi, b := release.CompareVersions(v, r.Max)
	if !version.MatchString(r.Min) || !version.MatchString(r.Max) || a != nil || b != nil || lo < 0 || hi >= 0 {
		return fmt.Errorf("version %q outside [%s,%s)", v, r.Min, r.Max)
	}
	return nil
}
func NexumVersion() string {
	info, ok := debug.ReadBuildInfo()
	if ok {
		for _, d := range info.Deps {
			if d.Path == "github.com/WillBeebe/nexum/v3" {
				if d.Replace != nil {
					d = d.Replace
				}
				return strings.TrimPrefix(d.Version, "v")
			}
		}
	}
	return ""
}
func (m Manifest) Validate() error {
	if m.Schema != 1 || !slug.MatchString(m.Name) || !version.MatchString(m.Version) || release.ValidateVersion(m.Version) != nil || !revision.MatchString(m.Revision) {
		return errors.New("invalid extension schema, name, version or revision")
	}
	if err := m.Nectere.check(activeconv.BinaryVersion); err != nil {
		return fmt.Errorf("Nectere: %w", err)
	}
	if err := m.Nexum.check(NexumVersion()); err != nil {
		return fmt.Errorf("Nexum: %w", err)
	}
	var primary string
	seen := map[string]bool{}
	for _, c := range m.Capabilities {
		if seen[c] {
			return fmt.Errorf("duplicate capability %q", c)
		}
		seen[c] = true
		if c == Witness {
			continue
		}
		if primary != "" {
			return errors.New("only one primary capability per extension")
		}
		primary = c
	}
	base := "agents/" + m.Name + "/"
	switch primary {
	case Agent:
		base += "agent.md"
	case Helper:
		base += "agent.json"
	case Skill:
		base = "skills/" + m.Name + "/SKILL.md"
	case Pipeline:
		base = "pipelines/components/" + m.Name + ".yaml"
	default:
		return fmt.Errorf("unknown primary capability %q", primary)
	}
	if m.Entry != base || seen[Witness] && primary != Agent && primary != Helper {
		return errors.New("entry or witness capability does not match kind")
	}
	if primary == Helper && m.Protocol != 1 || primary != Helper && m.Protocol != 0 {
		return errors.New("unsupported protocol")
	}
	files := map[string]bool{}
	cmd := ""
	if len(m.Files) > 128 {
		return errors.New("too many files")
	}
	for _, f := range m.Files {
		if !sha.MatchString(f.SHA256) || !fs.ValidPath(f.Path) || strings.ContainsAny(f.Path, "\\:\x00") || files[f.Source()] {
			return fmt.Errorf("invalid file or duplicate: %q", f.Path)
		}
		files[f.Source()] = true
		if f.Target != "" {
			if primary != Helper || !target.MatchString(f.Target) || !executable.MatchString(f.Path) || cmd != "" && cmd != f.Path {
				return fmt.Errorf("invalid helper target %q", f.Target)
			}
			cmd = f.Path
		} else if f.Path != m.Entry && !(primary == Skill && strings.HasPrefix(f.Path, "skills/"+m.Name+"/")) && !(primary == Pipeline && strings.HasPrefix(f.Path, "pipelines/components/"+m.Name+"/")) {
			return fmt.Errorf("unexpected file %s", f.Path)
		}
	}
	if !files[m.Entry] || primary == Helper && cmd == "" {
		return errors.New("missing entrypoint or helper binary")
	}
	return nil
}
func ParseManifest(data []byte, k ed25519.PublicKey) (Manifest, error) {
	var m Manifest
	if err := decode(data, &m); err != nil {
		return m, err
	}
	sig := m.Signature
	m.Signature = ""
	if err := verify(manifestDomain, m, sig, k); err != nil {
		return m, err
	}
	m.Signature = sig
	return m, m.Validate()
}
func parseIndex(data []byte, k ed25519.PublicKey) (Index, error) {
	var i Index
	if err := decode(data, &i); err != nil {
		return i, err
	}
	sig := i.Signature
	i.Signature = ""
	if err := verify(indexDomain, i, sig, k); err != nil {
		return i, err
	}
	if i.Schema != 1 || i.Sequence == 0 || len(i.Packages) == 0 {
		return i, errors.New("invalid registry index")
	}
	seen := map[string]bool{}
	for _, p := range i.Packages {
		if seen[p.Name] || !sha.MatchString(p.Manifest) {
			return i, errors.New("duplicate name or invalid manifest hash")
		}
		seen[p.Name] = true
	}
	i.Signature = sig
	return i, nil
}
