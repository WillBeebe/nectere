package recordpolicy

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestReadAgentHosts(t *testing.T) {
	home := isolatedHome(t)
	policy, err := Create(AdaAgents, filepath.Join(home, "key"), false, true)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Dir(policy)
	path := filepath.Join(dir, "ada-agents.hosts.json")
	if b, err := ReadAgentHosts(); err != nil || b != nil {
		t.Fatalf("expected local-only default, got %d bytes and %v", len(b), err)
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatal("reading optional hosts created a file")
	}

	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	reject := func(reason string) {
		t.Helper()
		if b, err := ReadAgentHosts(); err == nil || b != nil {
			t.Errorf("%s: expected an error without partial contents", reason)
		}
	}
	must(os.WriteFile(path, nil, 0600))
	reject("empty file")
	body := bytes.Repeat([]byte("x"), 4096)
	must(os.WriteFile(path, append(body, '\n'), 0600))
	reject("one byte over limit")
	must(os.WriteFile(path, body, 0600))
	if b, err := ReadAgentHosts(); err != nil || !bytes.Equal(b, body) {
		t.Fatalf("file at size limit was not read verbatim: %v", err)
	}

	must(os.Chmod(path, 0640))
	reject("group-readable file")
	must(os.Chmod(path, 0600))
	must(os.Chmod(dir, 0755))
	reject("public recordings directory")
	must(os.Chmod(dir, 0700))
	must(os.Link(path, path+".other"))
	reject("hard link")
	must(os.Remove(path))
	must(os.Symlink(path+".other", path))
	reject("symlink to private file")
	must(os.Remove(path))
	must(os.Mkdir(path, 0700))
	reject("directory in place of file")
}
