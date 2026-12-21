package execruntime

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func TestInvalidInitNeverPublishesReady(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "bin"), 0755); err != nil {
		t.Fatal(err)
	}
	const script = `#!/bin/sh
read -r frame || exit 1
echo '{"id":"init","type":"init_ack","ok":true,"agent":"wrong-agent","protocol_version":1}'
read -r frame
`
	if err := os.WriteFile(filepath.Join(root, "bin", "helper"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	pool, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	proc, err := pool.StartSpec("member", LaunchSpec{Command: "bin/helper", ExpectedAgent: "helper"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proc.Exchange(context.Background(), execagents.IncomingMessage{Type: "init", ID: "init"}, "init_ack"); err == nil {
		t.Fatal("accepted another agent's initialization")
	}
	select {
	case <-proc.ready:
		t.Fatal("published invalid process to waiting turns")
	default:
	}
	if pool.Get("member") != nil {
		t.Fatal("invalid process still cached")
	}
}
