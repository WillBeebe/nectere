package schema

import (
	"strings"
	"testing"
)

func TestLeaseWorkerSchema(t *testing.T) {
	const prefix = "name: local\nnodes:\n  - id: build\n    lease_worker: compile\n"
	p, err := ParseAndValidate([]byte(prefix+"  - id: review\n    depends_on: [build]\n    prompt: 'Review {{nodes.build.output}}'\n"), "")
	if err != nil {
		t.Fatal(err)
	}
	if worker := p.NodesByID["build"]; worker.LeaseWorker != "compile" || worker.Agent != "" || worker.PermissionPolicy != "" {
		t.Fatalf("unexpected worker defaults: %+v", worker)
	}
	for _, extra := range []string{
		"    command: [/bin/echo, hello]",
		"    write_dirs: [/]",
		"    model: test",
		"    agent: extra",
		"    swarm: true",
		"    prompt: ignored",
		"    uses: fake.yaml",
		"    session_mode: continue_session",
		"  - id: review\n    depends_on: [build]\n    session_from: build\n    session_mode: fork_session\n    prompt: review",
	} {
		if _, err := ParseAndValidate([]byte(prefix+extra+"\n"), ""); err == nil {
			t.Errorf("accepted conflicting worker setting %q", extra)
		}
	}
	if _, err := ParseAndValidate([]byte(strings.Replace(prefix, "compile", "../compile", 1)), ""); err == nil {
		t.Error("accepted a profile path as a worker name")
	}
}
