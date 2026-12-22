package compute

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"golang.org/x/sys/unix"
)

// A public offer carries the signed opaque profile digest, never the
// provider's absolute paths. An explicit Fabrica request may further narrow
// that profile. The command runner has no authenticated model broker.
func jobSpec(s leaseworker.Spec, j Job) (leaseworker.Spec, error) {
	if grants, ok := any(j.Request).(interface{ GrantsJSON() ([]byte, error) }); ok {
		raw, err := grants.GrantsJSON()
		if err != nil {
			return leaseworker.Spec{}, err
		}
		if raw != nil {
			var g struct {
				Models    []json.RawMessage            `json:"models"`
				Workspace []leaseworker.WorkspaceScope `json:"workspace"`
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&g); err != nil {
				return leaseworker.Spec{}, fmt.Errorf("unsupported execution grant: %w", err)
			}
			if len(g.Models) != 0 {
				return leaseworker.Spec{}, errors.New("command runner cannot enforce external model budgets")
			}
			s, err = s.WithWorkspaceScopes(g.Workspace)
			if err != nil {
				return leaseworker.Spec{}, err
			}
		}
	}
	if err := validateScopedProfile(s, j.Isolation, j.Outputs); err != nil {
		return leaseworker.Spec{}, err
	}
	return s, nil
}

func validateScopedProfile(s leaseworker.Spec, isolation string, outputs []string) error {
	if s.WorkspaceScopes == nil {
		return nil
	}
	if isolation != Isolated {
		return errors.New("workspace_scopes require linux-isolated execution")
	}
	if err := s.Validate(); err != nil {
		return err
	}
	for _, name := range outputs {
		if !s.AllowsOutput(name) {
			return fmt.Errorf("output %q is outside the writable workspace grants", name)
		}
	}
	return nil
}

// A nil selection is a legacy whole-template copy. A non-nil children map
// restricts traversal to the named components, including the empty set.
// At an explicitly granted directory, descend through all entries but keep
// enforcing the same descriptor and link checks on every descendant.
type templateSelection struct {
	kind     string
	children map[string]*templateSelection
}

func selectTemplate(s leaseworker.Spec) (*templateSelection, error) {
	if s.WorkspaceScopes == nil {
		return nil, nil
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	root := &templateSelection{children: map[string]*templateSelection{}}
	for _, g := range *s.WorkspaceScopes {
		rel, err := filepath.Rel(s.Workspace, g.Path)
		if err != nil || !filepath.IsLocal(rel) {
			return nil, errors.New("grant outside template")
		}
		node := root
		if rel != "." {
			for _, name := range strings.Split(rel, string(filepath.Separator)) {
				if node.children[name] == nil {
					node.children[name] = &templateSelection{children: map[string]*templateSelection{}}
				}
				node = node.children[name]
			}
		}
		node.kind = g.Kind
		node.children = nil
	}
	return root, nil
}

func (sel *templateSelection) entry(name string) *templateSelection {
	if sel == nil {
		return nil
	}
	if sel.children == nil {
		return &templateSelection{}
	}
	return sel.children[name]
}

func (sel *templateSelection) open(parent int, name string, directory bool) (int, error) {
	flags := unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	if directory {
		flags |= unix.O_DIRECTORY
	}
	if sel == nil {
		return unix.Openat(parent, name, flags, 0)
	}
	if directory && sel.kind == "file" || !directory && (sel.children != nil || sel.kind == "directory" || sel.kind == "repo") {
		return -1, errors.New("workspace grant type mismatch")
	}
	return openScopedEntry(parent, name, flags)
}
