package model

import (
	"encoding/json"
	"testing"
)

func TestInfoJSONZeroValueOmitsOptionalFields(t *testing.T) {
	t.Parallel()

	var info Info
	data, err := json.Marshal(info)
	if err != nil {
		t.Fatalf("json.Marshal(zero Info) failed: %v", err)
	}

	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("json.Unmarshal into map failed: %v", err)
	}

	requiredKeys := []string{
		"repo_root",
		"path",
		"uri",
		"branch",
		"base_commit",
	}
	for _, k := range requiredKeys {
		v, ok := raw[k]
		if !ok {
			t.Errorf("expected required key %q to be present in zero-value JSON", k)
			continue
		}
		if s, ok := v.(string); !ok || s != "" {
			t.Errorf("expected key %q to be empty string, got %#v", k, v)
		}
	}

	optionalKeys := []string{
		"common_git_dir",
		"snapshot_parent",
		"parent_worktree",
		"parent_branch",
		"merged_into_branch",
		"merged_commit",
		"merged_child_tip",
	}
	for _, k := range optionalKeys {
		if v, ok := raw[k]; ok {
			t.Errorf("expected omitempty key %q to be omitted, got %#v", k, v)
		}
	}

	if len(raw) != len(requiredKeys) {
		t.Errorf("unexpected key count: got %d, want %d (%v)", len(raw), len(requiredKeys), raw)
	}
}

func TestInfoJSONRoundTrip(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		info Info
	}{
		{
			name: "required_fields_only",
			info: Info{
				RepoRoot:   "/repo",
				Path:       "/repo/.worktrees/wt1",
				URI:        "file:///repo/.worktrees/wt1",
				Branch:     "swarm/wt1",
				BaseCommit: "0123456789abcdef0123456789abcdef01234567",
			},
		},
		{
			name: "all_fields_populated",
			info: Info{
				RepoRoot:         "/repo",
				CommonGitDir:     "/repo/.git",
				Path:             "/repo/.worktrees/wt2",
				URI:              "file:///repo/.worktrees/wt2",
				Branch:           "swarm/wt2",
				BaseCommit:       "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				SnapshotParent:   "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				ParentWorktree:   "/repo/.worktrees/wt1",
				ParentBranch:     "swarm/wt1",
				MergedIntoBranch: "main",
				MergedCommit:     "cccccccccccccccccccccccccccccccccccccccc",
				MergedChildTip:   "dddddddddddddddddddddddddddddddddddddddd",
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			data, err := json.Marshal(tc.info)
			if err != nil {
				t.Fatalf("json.Marshal failed: %v", err)
			}

			var got Info
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("json.Unmarshal failed: %v", err)
			}

			if got != tc.info {
				t.Errorf("round-trip mismatch:\n got: %+v\nwant: %+v", got, tc.info)
			}
		})
	}
}

func TestInfoJSONFieldNamesAndUnmarshalPartial(t *testing.T) {
	t.Parallel()

	in := Info{
		RepoRoot:         "/r",
		CommonGitDir:     "/r/.git",
		Path:             "/r/wt",
		URI:              "file:///r/wt",
		Branch:           "b",
		BaseCommit:       "base",
		SnapshotParent:   "snap",
		ParentWorktree:   "/r/p",
		ParentBranch:     "pb",
		MergedIntoBranch: "main",
		MergedCommit:     "mc",
		MergedChildTip:   "mct",
	}

	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var raw map[string]string
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("json.Unmarshal into map failed: %v", err)
	}

	expected := map[string]string{
		"repo_root":          "/r",
		"common_git_dir":     "/r/.git",
		"path":               "/r/wt",
		"uri":                "file:///r/wt",
		"branch":             "b",
		"base_commit":        "base",
		"snapshot_parent":    "snap",
		"parent_worktree":    "/r/p",
		"parent_branch":      "pb",
		"merged_into_branch": "main",
		"merged_commit":      "mc",
		"merged_child_tip":   "mct",
	}
	if len(raw) != len(expected) {
		t.Fatalf("expected %d JSON fields, got %d (%v)", len(expected), len(raw), raw)
	}
	for k, want := range expected {
		if got, ok := raw[k]; !ok || got != want {
			t.Errorf("field %q = %q (present=%v), want %q", k, got, ok, want)
		}
	}

	partialJSON := `{"repo_root":"/repo","path":"/repo/wt","branch":"feat","unknown_field":"ignored"}`
	var partial Info
	if err := json.Unmarshal([]byte(partialJSON), &partial); err != nil {
		t.Fatalf("json.Unmarshal partial failed: %v", err)
	}
	wantPartial := Info{
		RepoRoot: "/repo",
		Path:     "/repo/wt",
		Branch:   "feat",
	}
	if partial != wantPartial {
		t.Errorf("partial unmarshal mismatch: got %+v, want %+v", partial, wantPartial)
	}
}
