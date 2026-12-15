//go:build linux

package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/hanwen/go-fuse/v2/fs"
)

func TestAddressAndFrontier(t *testing.T) {
	raw := []byte(`{"record":"synthetic"}`)
	id := fmt.Sprintf("%x", sha256.Sum256(raw))
	author := fmt.Sprintf("%x", sha256.Sum256([]byte("key")))
	s := snapshot{Count: 1, Heads: map[string]string{author: id}}
	payload := []byte("[" + string(raw) + "]")
	if s.index(payload) != nil || string(s.files[id]) != string(raw) {
		t.Fatal("canonical bytes changed")
	}
	s.Heads = map[string]string{"../other": id}
	if s.index(payload) == nil {
		t.Fatal("bad author path")
	}
	s.Heads = map[string]string{author: author}
	if s.index(payload) == nil {
		t.Fatal("dangling head")
	}
}

func TestPrivateMount(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := checkMount(dir); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if checkMount(link) == nil {
		t.Fatal("mount through alias")
	}
	if err := os.WriteFile(filepath.Join(dir, "old"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if checkMount(dir) == nil {
		t.Fatal("mount over existing file")
	}
}

func TestReadOnly(t *testing.T) {
	f := &file{data: []byte("ok")}
	if _, ok := any(f).(fs.NodeWriter); ok {
		t.Fatal("unexpected write implementation")
	}
	for _, flag := range []uint32{syscall.O_WRONLY, syscall.O_RDWR, syscall.O_TRUNC, syscall.O_APPEND} {
		if _, _, err := f.Open(context.Background(), flag); err != syscall.EROFS {
			t.Fatal("write flags")
		}
	}
	res, err := f.Read(context.Background(), nil, make([]byte, 3), 1)
	if err != 0 || res.Size() != 1 {
		t.Fatal("short read")
	}
}
