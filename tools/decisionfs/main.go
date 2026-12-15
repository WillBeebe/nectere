//go:build linux

// Command decisionfs displays one immutable, verified decision snapshot.
// It never reads an input path after taking the snapshot.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type snapshot struct {
	Root  string            `json:"root"`
	Heads map[string]string `json:"heads"`
	Count int               `json:"nodes"`
	files map[string][]byte
}

var digest = regexp.MustCompile("^[0-9a-f]{64}$")

func verified(verifier, pins, nodes string) (snapshot, error) {
	var s snapshot
	if !filepath.IsAbs(verifier) || pins == "" || nodes == "" {
		return s, errors.New("provide -verifier with an absolute path, -pins and -nodes")
	}
	input, err := os.Open(nodes)
	if err != nil {
		return s, errors.New("cannot open graph")
	}
	defer input.Close()
	dir, err := os.MkdirTemp("", "decisionfs-")
	if err != nil {
		return s, err
	}
	defer os.RemoveAll(dir)
	// Consume only the verifier's private, canonical output. Re-reading the
	// user's graph after verification would admit a race with a replacement.
	target := filepath.Join(dir, "verified.json")
	cmd := exec.Command(verifier, "-pins", pins, "-store", target)
	cmd.Stdin = input
	result, err := cmd.Output()
	if err != nil || json.Unmarshal(result, &s) != nil || !digest.MatchString(s.Root) || len(s.Heads) == 0 {
		return s, errors.New("verification failed")
	}
	data, err := os.ReadFile(target)
	if err != nil {
		return s, errors.New("cannot read snapshot")
	}
	err = s.index(data)
	return s, err
}

func (s *snapshot) index(data []byte) error {
	var entries []json.RawMessage
	if json.Unmarshal(data, &entries) != nil || len(entries) != s.Count || s.Count < 1 {
		return errors.New("incomplete snapshot")
	}
	s.files = make(map[string][]byte, len(entries))
	for _, entry := range entries {
		// decision.Node.ID is SHA-256 of the signed node's canonical JSON.
		hash := sha256.Sum256(entry)
		s.files[hex.EncodeToString(hash[:])] = entry
	}
	for author, tip := range s.Heads {
		if !digest.MatchString(author) || s.files[tip] == nil {
			return errors.New("invalid frontier")
		}
	}
	return nil
}

func checkMount(path string) error {
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Getuid()) {
		return errors.New("use a private mount directory you own")
	}
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) != 0 {
		return errors.New("mount directory must be empty")
	}
	return nil
}

func mount(path string, s snapshot) error {
	if err := checkMount(path); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	root := &directory{}
	opts := &fs.Options{
		UID: uint32(os.Getuid()), GID: uint32(os.Getgid()), NullPermissions: true,
		MountOptions: fuse.MountOptions{FsName: "nectere-decisions", Name: "decisionfs",
			Options: []string{"ro", "noexec", "nodev", "nosuid", "default_permissions"}},
		OnAdd: func(c context.Context) {
			root.add(c, "root", []byte(s.Root+"\n"))
			heads, files := root.dir(c, "heads"), root.dir(c, "nodes")
			for author, tip := range s.Heads {
				heads.add(c, author, []byte(tip+"\n"))
			}
			for id, raw := range s.files {
				files.add(c, id, raw)
			}
		},
	}
	server, err := fs.Mount(path, root, opts)
	if err != nil {
		return err
	}
	done := make(chan struct{})
	go func() { server.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		if err := server.Unmount(); err != nil {
			return err
		}
		<-done
		return nil
	}
}

type directory struct{ fs.Inode }

func (d *directory) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	out.Mode = syscall.S_IFDIR | 0500
	return 0
}
func (d *directory) dir(ctx context.Context, name string) *directory {
	child := &directory{}
	d.AddChild(name, d.NewPersistentInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFDIR}), false)
	return child
}
func (d *directory) add(ctx context.Context, name string, data []byte) {
	node := d.NewPersistentInode(ctx, &file{data: data}, fs.StableAttr{Mode: syscall.S_IFREG})
	d.AddChild(name, node, false)
}

type file struct {
	fs.Inode
	data []byte
}

func (f *file) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	out.Mode = syscall.S_IFREG | 0400
	out.Size = uint64(len(f.data))
	return 0
}
func (f *file) Open(_ context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if flags&(syscall.O_ACCMODE|syscall.O_TRUNC|syscall.O_APPEND) != syscall.O_RDONLY {
		return nil, 0, syscall.EROFS
	}
	return nil, fuse.FOPEN_KEEP_CACHE, 0
}
func (f *file) Read(_ context.Context, _ fs.FileHandle, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if off < 0 {
		return nil, syscall.EINVAL
	}
	start := int(min(off, int64(len(f.data))))
	return fuse.ReadResultData(f.data[start:min(start+len(dest), len(f.data))]), 0
}

func run() error {
	verifier := flag.String("verifier", "", "absolute path to the trusted nectere-decisions executable")
	pins := flag.String("pins", "", "independent verification pins")
	nodes := flag.String("nodes", "", "complete signed snapshot")
	path := flag.String("mount", "", "empty private mount directory")
	flag.Parse()
	if flag.NArg() != 0 || *path == "" {
		return errors.New("expected -mount and no trailing arguments")
	}
	s, err := verified(*verifier, *pins, *nodes)
	if err != nil {
		return err
	}
	return mount(*path, s)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "decisionfs:", err)
		os.Exit(1)
	}
}
