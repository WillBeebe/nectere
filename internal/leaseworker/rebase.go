package leaseworker

import (
	"errors"
	"maps"
	"path/filepath"
	"slices"
	"strings"
)

// Clone detaches the operator-approved profile from caller-owned slices.
func (s Spec) Clone() Spec {
	s.Command = slices.Clone(s.Command)
	s.WriteDirs = slices.Clone(s.WriteDirs)
	s.Accelerators = slices.Clone(s.Accelerators)
	s.Env = maps.Clone(s.Env)
	if s.WorkspaceScopes != nil {
		scopes := slices.Clone(*s.WorkspaceScopes)
		s.WorkspaceScopes = &scopes
	}
	return s
}

// RebaseWorkspace preserves relative grants when a provider creates a private
// copy of a template. Validate both roots before accepting the new paths.
func (s Spec) RebaseWorkspace(root string) (Spec, error) {
	if err := s.Validate(); err != nil {
		return Spec{}, err
	}
	out := s.Clone()
	out.Workspace = root
	if out.WorkspaceScopes != nil {
		for i, grant := range *out.WorkspaceScopes {
			rel, err := filepath.Rel(s.Workspace, grant.Path)
			if err != nil || !filepath.IsLocal(rel) {
				return Spec{}, errors.New("workspace grant escapes template")
			}
			(*out.WorkspaceScopes)[i].Path = filepath.Join(root, rel)
		}
	}
	if err := out.Validate(); err != nil {
		return Spec{}, err
	}
	return out, nil
}

// AllowsOutput checks whether a relative output file is writable under the
// profile. The artifact reader must still verify the actual file at capture.
func (s Spec) AllowsOutput(rel string) bool {
	if !filepath.IsLocal(rel) || rel == "." || filepath.Clean(rel) != rel || strings.IndexByte(rel, 0) >= 0 {
		return false
	}
	if s.WorkspaceScopes == nil {
		return slices.ContainsFunc(s.WriteDirs, func(dir string) bool { return dir != rel && within(dir, rel) })
	}
	name := filepath.Join(s.Workspace, rel)
	return slices.ContainsFunc(*s.WorkspaceScopes, func(g WorkspaceScope) bool {
		if g.Access != "read_write" {
			return false
		}
		switch g.Kind {
		case "file":
			return name == g.Path
		case "directory", "repo":
			return name != g.Path && within(g.Path, name)
		}
		return false
	})
}
