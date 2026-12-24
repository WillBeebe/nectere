package swarm

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

const toolCapabilityFuseOverlayFS = "fuse_overlayfs"

// WorkspaceModeInput describes task, role, workspace layout, and target host
// capabilities evaluated by the compiled Fari 2 workspace_mode_policy.
type WorkspaceModeInput struct {
	ExplicitMode           string   // "", "auto", "inherit", "worktree", "cow"
	Role                   string   // RoleWorker, RoleVerifier, etc.
	ReadOnly               bool     // true for read-only tasks/workers
	HasForkFrom            bool     // true when forking an existing conversation
	WorkspaceDir           string   // local workspace dir or file:// URI (single git repo or multi-repo container)
	OwnedPaths             []string // task/request owned_paths or scoped_paths
	ReadPaths              []string // optional read_paths used to detect referenced sibling repos
	TargetHasFuseOverlayFS bool     // whether target host advertises "fuse_overlayfs"
}

// SubRepoResolution summarizes how a workspace directory and owned_paths map to
// a Git repository (direct repo vs single resolved child sub-repo vs multi-repo).
type SubRepoResolution struct {
	HasGitWorkspace    bool     `json:"has_git_workspace"`
	SingleGitRepo      bool     `json:"single_git_repo"`
	SpansMultiRepo     bool     `json:"spans_multi_repo"`
	IsMultiRepoParent  bool     `json:"is_multi_repo_parent"`
	ResolvedRepoDir    string   `json:"resolved_repo_dir,omitempty"`
	ContainerDir       string   `json:"container_dir,omitempty"`
	SubRepoName        string   `json:"sub_repo_name,omitempty"`
	StrippedOwnedPaths []string `json:"stripped_owned_paths,omitempty"`
	ChildRepos         []string `json:"child_repos,omitempty"`
	SiblingReadRepos   []string `json:"sibling_read_repos,omitempty"`
	Err                error    `json:"-"`
}

// WorkspaceModeDecision captures the Fari-evaluated workspace isolation mode
// ("cow" | "worktree" | "inherit") alongside resolved sub-repo metadata.
type WorkspaceModeDecision struct {
	Mode               string   `json:"mode"`
	Reason             string   `json:"reason,omitempty"`
	ResolvedRepoDir    string   `json:"resolved_repo_dir,omitempty"`
	ContainerDir       string   `json:"container_dir,omitempty"`
	SubRepoName        string   `json:"sub_repo_name,omitempty"`
	StrippedOwnedPaths []string `json:"stripped_owned_paths,omitempty"`
	SiblingReadRepos   []string `json:"sibling_read_repos,omitempty"`
	HasGitWorkspace    bool     `json:"has_git_workspace"`
	SingleGitRepo      bool     `json:"single_git_repo"`
	SpansMultiRepo     bool     `json:"spans_multi_repo"`
	IsMultiRepoParent  bool     `json:"is_multi_repo_parent"`
}

// HostAdvertisesFuseOverlayFS reports whether a host's advertised tool list
// includes "fuse_overlayfs".
func HostAdvertisesFuseOverlayFS(availableTools []string) bool {
	for _, raw := range availableTools {
		if strings.EqualFold(strings.TrimSpace(raw), toolCapabilityFuseOverlayFS) {
			return true
		}
	}
	return false
}

// LocalHostAdvertisesFuseOverlayFS reports whether the local host advertises
// working fuse-overlayfs support (respecting NECTERE_WORKTREE_BACKEND=worktree).
func LocalHostAdvertisesFuseOverlayFS(ctx context.Context) bool {
	if worktree.ResolveBackendMode() == worktree.BackendWorktree {
		return false
	}
	return worktree.ProbeOverlaySupport(ctx).Supported
}

// ResolveSubRepoTarget determines whether workspaceDir + ownedPaths resolve to a
// single Git repository (directly or via one child Git sub-repo inside a
// multi-repo container directory), and collects referenced sibling directories
// that should remain readable.
func ResolveSubRepoTarget(workspaceDir string, ownedPaths, readPaths []string) SubRepoResolution {
	dir := localPathFromWorkspaceRef(workspaceDir)
	if dir == "" {
		return SubRepoResolution{}
	}
	absDir := dir
	if a, err := filepath.Abs(dir); err == nil {
		absDir = filepath.Clean(a)
	}

	if worktree.IsGitRepoDir(absDir) {
		cleanOwned, escapes := inspectDirectRepoOwnedPaths(absDir, ownedPaths)
		if escapes {
			return SubRepoResolution{
				HasGitWorkspace: true,
				SingleGitRepo:   false,
				SpansMultiRepo:  true,
				ResolvedRepoDir: absDir,
				Err:             fmt.Errorf("owned_paths escape single git repository %q", absDir),
			}
		}
		return SubRepoResolution{
			HasGitWorkspace:    true,
			SingleGitRepo:      true,
			ResolvedRepoDir:    absDir,
			StrippedOwnedPaths: cleanOwned,
		}
	}

	children, cErr := worktree.DiscoverChildGitRepos(absDir)
	if cErr != nil || len(children) == 0 {
		return SubRepoResolution{}
	}

	out := SubRepoResolution{
		HasGitWorkspace:   true,
		IsMultiRepoParent: true,
		ContainerDir:      absDir,
		ChildRepos:        children,
	}
	resolvedRepo, stripped, childName, _, rErr := worktree.ResolveChildRepoForScopedPaths(absDir, ownedPaths)
	if rErr != nil {
		out.Err = rErr
		if strings.Contains(rErr.Error(), "multiple git repositories") && len(ownedPaths) > 0 {
			out.SpansMultiRepo = true
		}
		return out
	}
	if a, err := filepath.Abs(resolvedRepo); err == nil {
		resolvedRepo = filepath.Clean(a)
	}
	out.SingleGitRepo = true
	out.ResolvedRepoDir = resolvedRepo
	out.SubRepoName = childName
	out.StrippedOwnedPaths = stripped
	out.SiblingReadRepos = detectReferencedSiblingRepos(absDir, childName, readPaths, children)
	return out
}

// EvaluateWorkspaceMode evaluates the compiled Fari 2 workspace_mode_policy
// against the resolved workspace layout, role, read-only flag, and target host
// fuse_overlayfs capability.
func EvaluateWorkspaceMode(in WorkspaceModeInput) (WorkspaceModeDecision, error) {
	explicit := strings.ToLower(strings.TrimSpace(in.ExplicitMode))
	role := strings.ToLower(strings.TrimSpace(in.Role))
	if role == "" {
		role = RoleWorker
	}

	sub := ResolveSubRepoTarget(in.WorkspaceDir, in.OwnedPaths, in.ReadPaths)
	fariIn := WorkspaceModePolicySelectInput{
		ExplicitMode:           explicit,
		WorkerLike:             IsDispatchableWorkerRole(role),
		IsVerifier:             role == RoleVerifier,
		ReadOnly:               in.ReadOnly,
		HasForkFrom:            in.HasForkFrom,
		HasGitWorkspace:        sub.HasGitWorkspace,
		SingleGitRepo:          sub.SingleGitRepo,
		SpansMultiRepo:         sub.SpansMultiRepo,
		TargetHasFuseOverlayfs: in.TargetHasFuseOverlayFS,
	}
	res, err := WorkspaceModePolicySelect(fariIn)
	if err != nil {
		return WorkspaceModeDecision{}, err
	}
	if res.Ruling != "grant" {
		return WorkspaceModeDecision{}, fmt.Errorf("invalid workspace mode %q: %s", in.ExplicitMode, nonEmpty(res.Reason, "policy denied"))
	}
	return WorkspaceModeDecision{
		Mode:               res.Value,
		Reason:             res.Reason,
		ResolvedRepoDir:    sub.ResolvedRepoDir,
		ContainerDir:       sub.ContainerDir,
		SubRepoName:        sub.SubRepoName,
		StrippedOwnedPaths: sub.StrippedOwnedPaths,
		SiblingReadRepos:   sub.SiblingReadRepos,
		HasGitWorkspace:    sub.HasGitWorkspace,
		SingleGitRepo:      sub.SingleGitRepo,
		SpansMultiRepo:     sub.SpansMultiRepo,
		IsMultiRepoParent:  sub.IsMultiRepoParent,
	}, nil
}

func localPathFromWorkspaceRef(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "file://") {
		u, err := url.Parse(raw)
		if err != nil || strings.TrimSpace(u.Path) == "" {
			return ""
		}
		return filepath.Clean(u.Path)
	}
	return filepath.Clean(raw)
}

func inspectDirectRepoOwnedPaths(repoRoot string, ownedPaths []string) ([]string, bool) {
	if len(ownedPaths) == 0 {
		return nil, false
	}
	clean := make([]string, 0, len(ownedPaths))
	for _, raw := range ownedPaths {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		norm := filepath.ToSlash(s)
		if strings.HasPrefix(strings.ToLower(norm), "file://") {
			if local := localPathFromWorkspaceRef(norm); local != "" {
				rel, err := filepath.Rel(repoRoot, local)
				if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					return nil, true
				}
				clean = append(clean, filepath.ToSlash(rel))
				continue
			}
			return nil, true
		}
		if filepath.IsAbs(s) {
			rel, err := filepath.Rel(repoRoot, filepath.Clean(s))
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return nil, true
			}
			clean = append(clean, filepath.ToSlash(rel))
			continue
		}
		for _, seg := range strings.Split(norm, "/") {
			if seg == ".." {
				return nil, true
			}
		}
		trimmed := strings.TrimPrefix(norm, "./")
		if trimmed != "" {
			clean = append(clean, trimmed)
		}
	}
	return clean, false
}

func detectReferencedSiblingRepos(containerDir, subRepoName string, readPaths, childRepos []string) []string {
	if containerDir == "" || len(readPaths) == 0 {
		return nil
	}
	childSet := make(map[string]struct{}, len(childRepos))
	for _, c := range childRepos {
		childSet[c] = struct{}{}
	}
	seen := make(map[string]struct{})
	var out []string
	addIfSibling := func(seg string) {
		seg = strings.TrimSpace(seg)
		if seg == "" || seg == "." || seg == ".." || seg == subRepoName || strings.HasPrefix(seg, ".") {
			return
		}
		if strings.ContainsAny(seg, "/\\\x00") {
			return
		}
		if _, dup := seen[seg]; dup {
			return
		}
		if _, isChild := childSet[seg]; !isChild {
			cand := filepath.Join(containerDir, seg)
			fi, err := os.Lstat(cand)
			if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				return
			}
		}
		seen[seg] = struct{}{}
		out = append(out, seg)
	}

	for _, raw := range readPaths {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if strings.HasPrefix(strings.ToLower(s), "file://") || filepath.IsAbs(s) {
			local := localPathFromWorkspaceRef(s)
			if local == "" {
				continue
			}
			if rel, err := filepath.Rel(containerDir, local); err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				head, _, _ := strings.Cut(filepath.ToSlash(rel), "/")
				addIfSibling(head)
			}
			continue
		}
		norm := filepath.ToSlash(s)
		for strings.HasPrefix(norm, "./") {
			norm = strings.TrimPrefix(norm, "./")
		}
		// Allow one leading "../" when a read_path is written relative to the sub-repo.
		norm = strings.TrimPrefix(norm, "../")
		if norm == "" || strings.HasPrefix(norm, "../") {
			continue
		}
		head, _, _ := strings.Cut(norm, "/")
		addIfSibling(head)
	}
	slices.Sort(out)
	return out
}

func fileURIForLocalDir(dir string) string {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." {
		return ""
	}
	return (&url.URL{Scheme: "file", Path: clean}).String()
}
