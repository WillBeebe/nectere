package leaseworker

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestWorkspaceScopesJSONAndDigest(t *testing.T) {
	legacy := testProfile(t)
	root := legacy.Workspace
	var nilSlice []WorkspaceScope
	for _, tc := range []struct {
		name   string
		scopes *[]WorkspaceScope
	}{
		{"legacy", nil},
		{"deny", &[]WorkspaceScope{}},
		{"nil slice", &nilSlice},
		{"select", &[]WorkspaceScope{{"file", root + "/input", "read"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := legacy
			spec.WorkspaceScopes = tc.scopes
			b, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			var got Spec
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			if err := got.Validate(); err != nil {
				t.Fatal(err)
			}
			if (got.WorkspaceScopes == nil) != (tc.scopes == nil) || got.Digest(root) != spec.Digest(root) {
				t.Fatalf("scope semantics changed in transit: %s", b)
			}
			if tc.scopes == nil {
				if strings.Contains(string(b), "workspace_scopes") {
					t.Fatalf("legacy wire format changed: %s", b)
				}
				return
			}
			if got.Digest(root) == legacy.Digest(root) {
				t.Fatal("explicit scope missing from digest")
			}
			if len(*tc.scopes) == 0 {
				if !strings.Contains(string(b), `"workspace_scopes":[]`) || !got.blankWorkspace() {
					t.Fatalf("lost deny-all: %s", b)
				}
			} else if !reflect.DeepEqual(spec, got) {
				t.Fatalf("lost scopes: %s", b)
			}
		})
	}
	for _, bad := range []string{
		`{"workspace_scopes":null}`, `{"workspace_scopes":{}}`,
		`{"workspace_scopes":[{"unknown":true}]}`, `{"workspace_scope":[]}`,
		`{"workspace_scopes":[],"WORKSPACE_SCOPES":[{}]}`,
		`{"workspace_scopes":[{"access":"read","access":"read_write"}]}`,
	} {
		if err := json.Unmarshal([]byte(bad), new(Spec)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestIsRuntimePath(t *testing.T) {
	for _, root := range runtimePaths {
		if !IsRuntimePath(root) || !IsRuntimePath(root+"/dir/key") || IsRuntimePath(root+"-private/key") {
			t.Errorf("incorrect runtime containment for %q", root)
		}
	}
}

func TestWorkspaceScopeValidation(t *testing.T) {
	spec := testProfile(t)
	root := spec.Workspace
	grant := WorkspaceScope{"directory", root + "/src", "read"}
	for _, scopes := range [][]WorkspaceScope{
		{{"file", root, "read"}}, {{"file", "src", "read"}}, {{"file", root + "-other/source", "read"}},
		{{"file", root + "/a/../b", "read"}}, {{"file", root + "/a//b", "read"}},
		{{"file", root + "/*.go", "read"}}, {{"file", root + "/a\\b", "read"}}, {{"file", root + "/a\nb", "read"}},
		{{"unknown", root + "/a", "read"}}, {{"repo", root, "write"}}, {{"", root, "read"}},
		{grant, grant}, {grant, {"file", root + "/src/a", "read_write"}}, {grant, {"repo", root, "read"}},
	} {
		spec.WorkspaceScopes = &scopes
		if err := spec.Validate(); err == nil {
			t.Errorf("accepted %#v", scopes)
		}
	}
	spec.WorkspaceScopes = &[]WorkspaceScope{grant}
	spec.WriteDirs = []string{"out"}
	if err := spec.Validate(); err == nil {
		t.Fatal("combined legacy and scoped grants")
	}
	spec.WriteDirs = nil
	spec.Command = []string{"/workspace/private/worker"}
	if err := spec.Validate(); err == nil {
		t.Fatal("worker executable outside granted scope")
	}
	spec.Command = []string{"/workspace/src/worker"}
	if err := spec.Validate(); err != nil {
		t.Fatal(err)
	}
	spec.Command = []string{"/bin/echo"}
	spec.Workspace = "/usr/bin/project"
	spec.WorkspaceScopes = &[]WorkspaceScope{}
	if err := spec.Validate(); err == nil {
		t.Fatal("workspace also visible through runtime mount")
	}
}

func TestWithWorkspaceScopesOnlyNarrows(t *testing.T) {
	profile := testProfile(t)
	profile.WriteDirs = []string{"out"}
	root := profile.Workspace
	read := WorkspaceScope{"repo", root + "/src", "read"}
	write := WorkspaceScope{"directory", root + "/out", "read_write"}
	request := []WorkspaceScope{read, write}
	scoped, err := profile.WithWorkspaceScopes(request)
	if err != nil {
		t.Fatal(err)
	}
	request[0].Path = root
	if scoped.WorkspaceScopes == nil || len(scoped.WriteDirs) != 0 || (*scoped.WorkspaceScopes)[0] != read || profile.WorkspaceScopes != nil || len(profile.WriteDirs) != 1 {
		t.Fatalf("unexpected mutation: %+v", scoped)
	}
	for _, granted := range []WorkspaceScope{
		read, write, {"file", root + "/src/input", "read"}, {"file", root + "/out/res", "read_write"},
		{"directory", root + "/out", "read"},
	} {
		if _, err := scoped.WithWorkspaceScopes([]WorkspaceScope{granted}); err != nil {
			t.Errorf("cannot narrow to %v: %v", granted, err)
		}
	}
	for _, denied := range []WorkspaceScope{
		{"directory", root, "read_write"}, {"file", root + "/src/input", "read_write"}, {"repo", root + "/out2", "read_write"},
	} {
		if _, err := profile.WithWorkspaceScopes([]WorkspaceScope{denied}); err == nil {
			t.Errorf("legacy profile widened: %v", denied)
		}
	}
	for _, denied := range []WorkspaceScope{
		{"directory", root, "read"}, {"directory", root + "/src", "read"}, {"file", root + "/src/input", "read_write"}, {"repo", root + "/out2", "read"},
	} {
		if _, err := scoped.WithWorkspaceScopes([]WorkspaceScope{denied}); err == nil {
			t.Errorf("scoped profile widened: %v", denied)
		}
	}
	deny, err := scoped.WithWorkspaceScopes(nil)
	if err != nil || !deny.blankWorkspace() {
		t.Fatalf("empty request %v, %v", deny, err)
	}
	if _, err := deny.WithWorkspaceScopes([]WorkspaceScope{read}); err == nil {
		t.Fatal("empty scope widened")
	}
}

func TestVerifyScopedWorkspaceMounts(t *testing.T) {
	const system = "100 99 0:42 / / ro - tmpfs tmpfs rw\n" +
		"103 100 0:43 / /proc rw - proc proc rw\n" +
		"105 100 0:45 / /tmp rw - tmpfs tmpfs rw\n"
	const blank = "106 100 0:46 / /workspace ro - tmpfs tmpfs rw\n"
	const full = "106 100 8:1 /srv/work /workspace rw - ext4 /dev/sda1 rw\n"
	const read = "107 106 8:1 /srv/work/src/a /workspace/src/a ro - ext4 /dev/sda1 rw\n"
	const write = "108 106 8:1 /srv/work/out /workspace/out rw - ext4 /dev/sda1 rw\n"
	const valid = system + blank + read + write
	spec := Spec{Workspace: "/srv/work", WorkspaceScopes: &[]WorkspaceScope{
		{"file", "/srv/work/src/a", "read"}, {"directory", "/srv/work/out", "read_write"},
	}}
	if err := verifySandboxMountInfoForSpec(valid, spec); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		system + full + read + write, system + strings.Replace(full, "workspace rw", "workspace ro", 1) + read + write,
		system + blank + read, system + blank + write, valid + read,
		strings.Replace(valid, "src/a ro", "src/a rw", 1), strings.Replace(valid, "out rw", "out ro", 1),
		strings.Replace(valid, "workspace ro", "workspace rw", 1), valid + strings.ReplaceAll(read, "src/a", "private"),
	} {
		if err := verifySandboxMountInfoForSpec(bad, spec); err == nil {
			t.Errorf("accepted incorrect mount layout: %s", bad)
		}
	}
	spec.WorkspaceScopes = &[]WorkspaceScope{}
	if err := verifySandboxMountInfoForSpec(system+blank, spec); err != nil {
		t.Fatal(err)
	}
	if err := verifySandboxMountInfoForSpec(system+blank+read, spec); err == nil {
		t.Fatal("unexpected grant in empty workspace")
	}
	spec.WorkspaceScopes = &[]WorkspaceScope{{"repo", "/srv/work", "read_write"}}
	if err := verifySandboxMountInfoForSpec(system+full, spec); err != nil {
		t.Fatal(err)
	}
}
