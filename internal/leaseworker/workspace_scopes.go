package leaseworker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// WorkspaceScope names an absolute host path in the configured workspace.
// Repo grants require a local .git directory. No host path is imported for
// an explicitly empty scope list. A missing list selects the legacy profile.
type WorkspaceScope struct {
	Kind   string `json:"kind"`
	Path   string `json:"path"`
	Access string `json:"access"`
}

var runtimePaths = []string{"/usr/bin", "/usr/lib", "/usr/lib64", "/usr/include", "/usr/share", "/bin", "/lib", "/lib64"}

// IsRuntimePath reports whether a canonical host path is under a system
// mount visible to workers independently of the workspace grant.
func IsRuntimePath(p string) bool {
	return slices.ContainsFunc(runtimePaths, func(root string) bool { return within(root, p) })
}

// A non-nil pointer to a nil slice also means deny all. Encode it as [] so
// the operator profile, task digest and supervisor request agree.
type specJSON Spec

func (s Spec) MarshalJSON() ([]byte, error) {
	if s.WorkspaceScopes != nil && *s.WorkspaceScopes == nil {
		s.WorkspaceScopes = &[]WorkspaceScope{}
	}
	return json.Marshal(specJSON(s))
}

func (s *Spec) UnmarshalJSON(data []byte) error {
	var wire struct {
		specJSON
		Scopes json.RawMessage `json:"workspace_scopes"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&wire); err != nil {
		return err
	}
	if wire.Scopes != nil {
		if err := uniqueScopeFields(data); err != nil {
			return err
		}
		var scopes []WorkspaceScope
		dec = json.NewDecoder(bytes.NewReader(wire.Scopes))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&scopes); err != nil {
			return fmt.Errorf("workspace_scopes: %w", err)
		}
		if scopes == nil {
			return errors.New("workspace_scopes must be an array, use [] to deny all")
		}
		wire.WorkspaceScopes = &scopes
	}
	*s = Spec(wire.specJSON)
	return nil
}

// encoding/json otherwise accepts later values for repeated keys. Reject
// ambiguous profiles before an empty grant or read-only mode can be replaced.
func uniqueScopeFields(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var walk func() error
	walk = func() error {
		first, err := dec.Token()
		if err != nil || (first != json.Delim('{') && first != json.Delim('[')) {
			return err
		}
		seen := make(map[string]bool)
		for dec.More() {
			if first == json.Delim('{') {
				key, err := dec.Token()
				if err != nil {
					return err
				}
				k := strings.ToLower(key.(string))
				if seen[k] {
					return fmt.Errorf("duplicate worker profile field %q", key)
				}
				seen[k] = true
			}
			if err := walk(); err != nil {
				return err
			}
		}
		_, err = dec.Token()
		return err
	}
	return walk()
}

func (s Spec) validateWorkspaceScopes() error {
	if s.WorkspaceScopes == nil {
		return nil
	}
	if len(s.WriteDirs) != 0 {
		return errors.New("workspace_scopes and write_dirs cannot be combined")
	}
	for _, runtime := range runtimePaths {
		if within(runtime, s.Workspace) || within(s.Workspace, runtime) {
			return fmt.Errorf("workspace overlaps runtime mount %q", runtime)
		}
	}
	scopes := *s.WorkspaceScopes
	paths := make(map[string]bool, len(scopes))
	for i, grant := range scopes {
		p := grant.Path
		if !utf8.ValidString(p) || !path.IsAbs(p) || path.Clean(p) != p || !within(s.Workspace, p) ||
			strings.ContainsAny(p, `\*?[]`) || strings.IndexFunc(p, unicode.IsControl) >= 0 || strings.TrimSpace(p) != p {
			return fmt.Errorf("workspace_scopes[%d] requires a clean absolute path inside the workspace", i)
		}
		switch grant.Kind {
		case "file":
			if p == s.Workspace {
				return errors.New("the workspace root cannot be a file")
			}
		case "directory", "repo":
		default:
			return fmt.Errorf("workspace_scopes[%d] has unsupported kind %q", i, grant.Kind)
		}
		if grant.Access != "read" && grant.Access != "read_write" {
			return fmt.Errorf("workspace_scopes[%d] requires read or read_write access", i)
		}
		if paths[p] {
			return fmt.Errorf("duplicate workspace scope %q", p)
		}
		paths[p] = true
	}
	for p := range paths {
		for parent := path.Dir(p); parent != "/"; parent = path.Dir(parent) {
			if paths[parent] {
				return fmt.Errorf("overlapping workspace scopes %q and %q", p, parent)
			}
		}
	}
	if len(s.Command) != 0 && within("/workspace", s.Command[0]) && !slices.ContainsFunc(scopes, func(g WorkspaceScope) bool {
		target := s.sandboxPath(g)
		if g.Kind == "file" {
			return s.Command[0] == target
		}
		return strings.HasPrefix(s.Command[0], target+"/")
	}) {
		return errors.New("worker command is outside the granted workspace scopes")
	}
	return nil
}

// WithWorkspaceScopes narrows the operator's grants to an admitted request.
// Even a nil input slice is an explicit request for an empty workspace.
func (s Spec) WithWorkspaceScopes(scopes []WorkspaceScope) (Spec, error) {
	if err := s.Validate(); err != nil {
		return Spec{}, err
	}
	out := s.Clone()
	out.WriteDirs = nil
	requestedScopes := append([]WorkspaceScope{}, scopes...)
	out.WorkspaceScopes = &requestedScopes
	if err := out.Validate(); err != nil {
		return Spec{}, err
	}
	for _, requested := range *out.WorkspaceScopes {
		if !s.coversWorkspaceScope(requested) {
			return Spec{}, fmt.Errorf("workspace scope %q exceeds the operator profile", requested.Path)
		}
	}
	return out, nil
}

func (s Spec) coversWorkspaceScope(requested WorkspaceScope) bool {
	if s.WorkspaceScopes == nil {
		if requested.Access == "read" {
			return true
		}
		return slices.ContainsFunc(s.WriteDirs, func(rel string) bool {
			base := filepath.Join(s.Workspace, rel)
			return within(base, requested.Path) && (requested.Path != base || requested.Kind != "file")
		})
	}
	return slices.ContainsFunc(*s.WorkspaceScopes, func(allowed WorkspaceScope) bool {
		if !within(allowed.Path, requested.Path) || (allowed.Access != "read_write" && requested.Access != "read") {
			return false
		}
		if allowed.Path == requested.Path {
			return requested.Kind == allowed.Kind
		}
		return allowed.Kind != "file" && requested.Kind != "repo"
	})
}

func (s Spec) blankWorkspace() bool {
	return s.WorkspaceScopes != nil && (len(*s.WorkspaceScopes) == 0 || (*s.WorkspaceScopes)[0].Path != s.Workspace)
}

func (s Spec) sandboxPath(scope WorkspaceScope) string {
	return path.Join("/workspace", strings.TrimPrefix(scope.Path, s.Workspace))
}
