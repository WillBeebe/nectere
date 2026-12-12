// Package model defines transport-independent worktree records.
package model

type Info struct {
	RepoRoot         string `json:"repo_root"`
	CommonGitDir     string `json:"common_git_dir,omitempty"`
	Path             string `json:"path"`
	URI              string `json:"uri"`
	Branch           string `json:"branch"`
	BaseCommit       string `json:"base_commit"`
	SnapshotParent   string `json:"snapshot_parent,omitempty"`
	ParentWorktree   string `json:"parent_worktree,omitempty"`
	ParentBranch     string `json:"parent_branch,omitempty"`
	MergedIntoBranch string `json:"merged_into_branch,omitempty"`
	MergedCommit     string `json:"merged_commit,omitempty"`
	MergedChildTip   string `json:"merged_child_tip,omitempty"`
}
