package recordpolicy

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"
)

var (
	safeID     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`)
	unsafePath = errors.New("recording paths must be owner-controlled, with private policy and key files")
)

const dirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC

func ownerDir(fd int, private bool) bool {
	var st unix.Stat_t
	return unix.Fstat(fd, &st) == nil && int(st.Uid) == os.Geteuid() &&
		st.Mode&0022 == 0 && (!private || st.Mode&0777 == 0700)
}

// Pin the config directory and walk its children by descriptor. Only the
// CLI creates directories. Missing policies never cause writes by the daemon.
func policyDir(id string, create bool) (int, string, error) {
	if !safeID.MatchString(id) {
		return -1, "", errors.New("invalid recording swarm ID")
	}
	base, err := os.UserConfigDir()
	if err != nil || !filepath.IsAbs(base) {
		return -1, "", unsafePath
	}
	if create {
		if err := os.MkdirAll(base, 0700); err != nil {
			return -1, "", err
		}
	}
	fd, err := unix.Open(base, dirFlags, 0)
	if err != nil {
		return -1, "", err
	}
	if !ownerDir(fd, false) {
		unix.Close(fd)
		return -1, "", unsafePath
	}
	for _, child := range []string{"nectere", "recordings"} {
		if create {
			if err := unix.Mkdirat(fd, child, 0700); err != nil && err != unix.EEXIST {
				unix.Close(fd)
				return -1, "", err
			}
		}
		next, err := unix.Openat(fd, child, dirFlags, 0)
		unix.Close(fd)
		if err != nil {
			return -1, "", err
		}
		fd = next
		if !ownerDir(fd, child == "recordings") {
			unix.Close(fd)
			return -1, "", unsafePath
		}
	}
	return fd, filepath.Join(base, "nectere", "recordings", id+".fari"), nil
}

func privateFile(dir int, path string, flags int) (*os.File, error) {
	fd, err := unix.Openat(dir, filepath.Base(path), flags|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || int(st.Uid) != os.Geteuid() ||
		st.Mode&07777 != 0600 || st.Nlink != 1 {
		unix.Close(fd)
		return nil, unsafePath
	}
	return os.NewFile(uintptr(fd), path), nil
}

// Load checks the file's owner, permissions, binding and complete Fari
// source every time. On any failure it returns a zero, denying policy.
func Load(swarmID string) (Policy, error) {
	dir, path, err := policyDir(swarmID, false)
	if err != nil {
		return Policy{}, err
	}
	defer unix.Close(dir)
	file, err := privateFile(dir, path, unix.O_RDONLY)
	if err != nil {
		return Policy{}, err
	}
	defer file.Close()
	return readPolicy(swarmID, file)
}

// AgentSocket resolves the same private directory in the gateway and
// dashboard processes. Neither a call nor a dashboard request can choose a
// destination. The socket name changes when the policy or key changes.
func AgentSocket(p Policy) (string, error) {
	if !p.Allows(true) || !strings.HasPrefix(p.source, "fari 2\n"+binding(AdaAgents)+"\n") {
		return "", invalid
	}
	dir, path, err := policyDir(AdaAgents, false)
	if err != nil {
		return "", err
	}
	unix.Close(dir)
	return filepath.Join(filepath.Dir(path), "ada-"+p.Digest()[:16]+".sock"), nil
}

// ReadAgentHosts reads an optional operator-only list beside the Ada policy.
// Never accept a connection target from a dashboard, recording or gateway.
func ReadAgentHosts() ([]byte, error) {
	dir, _, err := policyDir(AdaAgents, false)
	if err != nil {
		return nil, err
	}
	defer unix.Close(dir)
	file, err := privateFile(dir, "ada-agents.hosts.json", os.O_RDONLY)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	b, err := io.ReadAll(io.LimitReader(file, 4097))
	if err != nil || len(b) == 0 || len(b) > 4096 {
		return nil, unsafePath
	}
	return b, nil
}

func readPolicy(id string, f *os.File) (Policy, error) {
	src, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return Policy{}, err
	}
	return parse(id, string(src))
}

const newFile = unix.O_CREAT | unix.O_EXCL | unix.O_WRONLY

// During rollback, leave a file that has replaced ours alone.
func discardNew(dir int, f *os.File) {
	name := filepath.Base(f.Name())
	var opened, current unix.Stat_t
	if unix.Fstat(int(f.Fd()), &opened) == nil &&
		unix.Fstatat(dir, name, &current, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		opened.Dev == current.Dev && opened.Ino == current.Ino {
		_ = unix.Unlinkat(dir, name, 0)
	}
}

// Create provisions an encryption key and the policy that permits its use.
// Reserve the policy path exclusively, then publish the enabled decision
// only after its key is safely written. Never print or replace a key.
func Create(swarmID, keyPath string, instructions, private bool) (string, error) {
	if swarmID == AdaAgents && (instructions || !private) {
		return "", errors.New("Ada agents require private capture only")
	}
	if keyPath == "" || !instructions && !private {
		return "", errors.New("specify a key path and at least one recording scope")
	}
	keyDir, err := unix.Open(filepath.Dir(keyPath), dirFlags, 0)
	if err != nil {
		return "", err
	}
	defer unix.Close(keyDir)
	if !ownerDir(keyDir, false) {
		return "", unsafePath
	}
	dir, path, err := policyDir(swarmID, true)
	if err != nil {
		return "", err
	}
	defer unix.Close(dir)
	file, err := privateFile(dir, path, newFile)
	if err != nil {
		return "", err
	}
	defer file.Close()
	kf, err := privateFile(keyDir, keyPath, newFile)
	if err != nil {
		discardNew(dir, file)
		return "", err
	}
	defer kf.Close()
	var key [32]byte
	defer clear(key[:])
	rand.Read(key[:])
	var encoded [45]byte
	defer clear(encoded[:])
	base64.StdEncoding.Encode(encoded[:], key[:])
	encoded[44] = '\n'
	if _, err = kf.Write(encoded[:]); err == nil {
		err = kf.Sync()
	}
	if err == nil {
		_, err = file.WriteString(render(swarmID, sha256.Sum256(key[:]), RecordingCaptureInput{
			Enabled: true, Instructions: instructions, PrivateExchanges: private,
		}))
	}
	if err == nil {
		err = file.Sync()
	}
	if err != nil {
		discardNew(dir, file)
		discardNew(keyDir, kf)
		return "", err
	}
	return path, nil
}

// Disable keeps the key, permissions and scope choices intact. Truncate
// first so that an interrupted update will also deny new capture.
func Disable(swarmID string) (string, error) {
	dir, path, err := policyDir(swarmID, false)
	if err != nil {
		return "", err
	}
	defer unix.Close(dir)
	f, err := privateFile(dir, path, unix.O_RDWR)
	if err != nil {
		return "", err
	}
	defer f.Close()
	p, err := readPolicy(swarmID, f)
	if err != nil {
		return "", err
	}
	src := strings.Replace(p.source, "input enabled true", "input enabled false", 1)
	if src != p.source {
		if err := f.Truncate(0); err != nil {
			return "", err
		}
		if _, err := f.WriteAt([]byte(src), 0); err != nil {
			return "", err
		}
		if err := f.Sync(); err != nil {
			return "", err
		}
	}
	return path, nil
}
