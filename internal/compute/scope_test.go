//go:build linux || darwin

package compute

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

func TestScopedProfileTemplateAndPrivateWorkspace(t *testing.T) {
	spec := testSpec(t, []string{"/bin/true"})
	spec.WorkspaceScopes = &[]leaseworker.WorkspaceScope{
		{Kind: "file", Path: filepath.Join(spec.Workspace, "input"), Access: "read"},
		{Kind: "directory", Path: filepath.Join(spec.Workspace, "out"), Access: "read_write"},
		{Kind: "file", Path: filepath.Join(spec.Workspace, "log"), Access: "read_write"},
	}
	for _, newRunner := range []func(leaseworker.Spec, string, string) (Runner, error){NewRunner, NewProviderRunner} {
		if _, err := newRunner(spec, Cooperative, testWorkspace(t)); err == nil {
			t.Fatal("cooperative scope accepted")
		}
	}
	now := time.Now()
	d := testDecision(spec, Isolated, testUnitA, now.Add(time.Minute))
	p := Profile{Name: "build", Isolation: Isolated, Spec: spec, Outputs: []string{"out/report", "log"}}
	d.Request.Job.Outputs = p.Outputs
	if err := p.Permits(d.Request.Job); err != nil {
		t.Fatal(err)
	}
	copy := cloneProfile(p)
	(*copy.Spec.WorkspaceScopes)[0].Access = "read_write"
	if err := copy.Permits(d.Request.Job); err == nil || (*spec.WorkspaceScopes)[0].Access != "read" {
		t.Fatal("altered grant changed approved profile")
	}
	for _, name := range []string{"input", "../escape", "out/../input", "out", "out2/report", "log/child", "."} {
		p.Outputs = []string{name}
		bad := d.Request.Job
		bad.Outputs = p.Outputs
		if err := p.Permits(bad); err == nil {
			t.Fatalf("accepted output %q", name)
		}
	}
	private := testWorkspace(t)
	rebased, err := spec.RebaseWorkspace(private)
	if err != nil {
		t.Fatal(err)
	}
	ctx := contextWithTemplateWorkspace(context.Background(), spec)
	effective, _, err := prepareLaunch(ctx, d, rebased, Isolated, now)
	if err != nil || (*effective.WorkspaceScopes)[1].Path != filepath.Join(private, "out") || (*spec.WorkspaceScopes)[1].Path != filepath.Join(spec.Workspace, "out") {
		t.Fatalf("private grant %+v %v", effective, err)
	}
	(*rebased.WorkspaceScopes)[0].Access = "read_write"
	if _, _, err := prepareLaunch(ctx, d, rebased, Isolated, now); err == nil {
		t.Fatal("accepted changed private profile")
	}
}

func TestFabricaGrantNarrowsLaunch(t *testing.T) {
	spec := testSpec(t, []string{"/bin/true"})
	spec.WorkspaceScopes = &[]leaseworker.WorkspaceScope{{Kind: "directory", Path: spec.Workspace, Access: "read_write"}}
	now := time.Now()
	d := testDecision(spec, Isolated, testUnitA, now.Add(time.Minute))
	d.Request.Job.Outputs = nil
	setter, ok := any(&d.Request.Job.Request).(interface{ SetGrantsJSON([]byte) error })
	if !ok {
		t.Skip("published capacity-only Fabrica")
	}
	private := testWorkspace(t)
	rebased, err := spec.RebaseWorkspace(private)
	if err != nil {
		t.Fatal(err)
	}
	ctx := contextWithTemplateWorkspace(context.Background(), spec)
	setScope := func(path string) {
		t.Helper()
		raw, err := json.Marshal(map[string]any{"workspace": []leaseworker.WorkspaceScope{{Kind: "file", Path: path, Access: "read"}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := setter.SetGrantsJSON(raw); err != nil {
			t.Fatal(err)
		}
	}
	setScope(filepath.Join(spec.Workspace, "input"))
	original := JobDigest(d.Request.Job)
	if _, _, err := prepareLaunch(ctx, d, rebased, Isolated, now); err == nil {
		t.Fatal("runner received broader template instead of scoped copy")
	}
	privateSpec := func() leaseworker.Spec {
		t.Helper()
		approved, err := jobSpec(spec, d.Request.Job)
		if err != nil {
			t.Fatal(err)
		}
		copy, err := approved.RebaseWorkspace(private)
		if err != nil {
			t.Fatal(err)
		}
		return copy
	}
	rebased = privateSpec()
	s, _, err := prepareLaunch(ctx, d, rebased, Isolated, now)
	if err != nil || s.WorkspaceScopes == nil || len(*s.WorkspaceScopes) != 1 || (*s.WorkspaceScopes)[0] != (leaseworker.WorkspaceScope{Path: filepath.Join(private, "input"), Kind: "file", Access: "read"}) {
		t.Fatalf("narrowed spec %+v %v", s, err)
	}
	setScope(filepath.Join(private, "input"))
	if JobDigest(d.Request.Job) == original {
		t.Fatal("grant excluded from job digest")
	}
	if _, _, err := prepareLaunch(ctx, d, rebased, Isolated, now); err == nil {
		t.Fatal("accepted request outside template")
	}
	if err := setter.SetGrantsJSON([]byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	rebased = privateSpec()
	s, _, err = prepareLaunch(ctx, d, rebased, Isolated, now)
	if err != nil || s.WorkspaceScopes == nil || len(*s.WorkspaceScopes) != 0 {
		t.Fatal("lost explicit empty grant", err)
	}
	d.Request.Job.Outputs = []string{"out"}
	if _, _, err := prepareLaunch(ctx, d, rebased, Isolated, now); err == nil {
		t.Fatal("read back output with no grant")
	}
	d.Request.Job.Outputs = nil
	if err := setter.SetGrantsJSON([]byte(`{"models":[{"model":"local","max_tokens":3}]}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := prepareLaunch(ctx, d, rebased, Isolated, now); err == nil {
		t.Fatal("accepted model budget without provider enforcement")
	}
}

func TestScopedTemplateSelectsOnlyGrantedPaths(t *testing.T) {
	s := testSpec(t, []string{"/bin/true"})
	s.WorkspaceScopes = &[]leaseworker.WorkspaceScope{
		{Kind: "file", Path: filepath.Join(s.Workspace, "src", "input"), Access: "read"},
		{Kind: "directory", Path: filepath.Join(s.Workspace, "out"), Access: "read_write"},
	}
	sel, err := selectTemplate(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(sel.children) != 2 || len(sel.children["src"].children) != 1 || sel.children["src"].children["input"].kind != "file" || sel.children["out"].children != nil || sel.children["out"].entry("nested") == nil {
		t.Fatal("incorrect recursive copy scope")
	}
	*s.WorkspaceScopes = nil
	sel, err = selectTemplate(s)
	if err != nil || sel == nil || sel.children == nil || len(sel.children) != 0 {
		t.Fatal("deny all did not select an empty copy")
	}
	s.WorkspaceScopes = nil
	if sel, err = selectTemplate(s); err != nil || sel != nil {
		t.Fatal("legacy profile changed")
	}
}
