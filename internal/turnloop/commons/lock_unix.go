//go:build unix

package commons

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"golang.org/x/sys/unix"
)

type fileIdentity struct {
	dev uint64
	ino uint64
}

var (
	activePoolMu   sync.Mutex
	activePoolInos = make(map[fileIdentity]struct{})
)

type ownerLock struct {
	realPath    string
	fid         fileIdentity
	primaryLock *os.File
	sidecarLock *os.File
	released    bool
}

func acquireSoleOwnerLock(path string) (*ownerLock, error) {
	absPath, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("resolve pool database path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return nil, fmt.Errorf("create pool state directory: %w", err)
	}

	activePoolMu.Lock()
	defer activePoolMu.Unlock()

	var st unix.Stat_t
	if err := unix.Stat(absPath, &st); errors.Is(err, unix.ENOENT) {
		f, openErr := os.OpenFile(absPath, os.O_CREATE|os.O_RDWR, 0o600)
		if openErr != nil {
			return nil, fmt.Errorf("create pool database file: %w", openErr)
		}
		if err := errors.Join(unix.Fstat(int(f.Fd()), &st), f.Close()); err != nil {
			return nil, fmt.Errorf("stat new pool database: %w", err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("stat pool database: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return nil, fmt.Errorf("%w: pool database path must be a regular file", ErrInvalidConfig)
	}
	if st.Nlink != 1 {
		return nil, fmt.Errorf("%w: %s has link count %d", ErrHardlinkRejected, absPath, st.Nlink)
	}

	fid := fileIdentity{dev: uint64(st.Dev), ino: uint64(st.Ino)}
	if _, held := activePoolInos[fid]; held {
		return nil, fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, absPath)
	}

	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return nil, fmt.Errorf("resolve canonical pool database path: %w", err)
	}
	if !utf8.ValidString(realPath) {
		return nil, fmt.Errorf("%w: resolved path is not valid UTF-8", ErrInvalidConfig)
	}

	primaryLock, err := acquirePrimaryPoolFlock(realPath, fid)
	if err != nil {
		return nil, err
	}

	lockPath := realPath + ".lock"
	sidecarLock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return nil, fmt.Errorf("open pool lock sidecar: %w", err)
	}
	if err := unix.Flock(int(sidecarLock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = sidecarLock.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, realPath)
		}
		return nil, fmt.Errorf("flock pool sidecar: %w", err)
	}

	var lockFdSt, lockPathSt unix.Stat_t
	if err := unix.Fstat(int(sidecarLock.Fd()), &lockFdSt); err != nil {
		_ = unix.Flock(int(sidecarLock.Fd()), unix.LOCK_UN)
		_ = sidecarLock.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return nil, fmt.Errorf("stat pool lock fd: %w", err)
	}
	if err := unix.Stat(lockPath, &lockPathSt); err != nil || lockFdSt.Dev != lockPathSt.Dev || lockFdSt.Ino != lockPathSt.Ino {
		_ = unix.Flock(int(sidecarLock.Fd()), unix.LOCK_UN)
		_ = sidecarLock.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return nil, fmt.Errorf("%w: %w: lock sidecar replaced during open", contract.ErrOwnerUnavailable, ErrOwnerLocked)
	}

	if err := verifySingleLinkIdentity(realPath, fid); err != nil {
		_ = unix.Flock(int(sidecarLock.Fd()), unix.LOCK_UN)
		_ = sidecarLock.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return nil, err
	}

	activePoolInos[fid] = struct{}{}
	return &ownerLock{
		realPath:    realPath,
		fid:         fid,
		primaryLock: primaryLock,
		sidecarLock: sidecarLock,
	}, nil
}

func acquirePrimaryPoolFlock(realPath string, fid fileIdentity) (*os.File, error) {
	if runtime.GOOS == "linux" {
		f, err := os.OpenFile(realPath, os.O_RDWR|unix.O_NOFOLLOW, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open pool database for inode flock: %w", err)
		}
		var st unix.Stat_t
		if err := unix.Fstat(int(f.Fd()), &st); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("stat pool database fd: %w", err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Dev) != fid.dev || uint64(st.Ino) != fid.ino {
			_ = f.Close()
			return nil, fmt.Errorf("%w: %w: database identity changed before lock", contract.ErrOwnerUnavailable, ErrOwnerLocked)
		}
		if st.Nlink != 1 {
			_ = f.Close()
			return nil, fmt.Errorf("%w: %s has link count %d", ErrHardlinkRejected, realPath, st.Nlink)
		}
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			_ = f.Close()
			if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
				return nil, fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, realPath)
			}
			return nil, fmt.Errorf("flock pool database inode: %w", err)
		}
		return f, nil
	}

	dirPath := filepath.Dir(realPath)
	dirFile, err := os.Open(dirPath)
	if err != nil {
		return nil, fmt.Errorf("open pool state parent directory for flock: %w", err)
	}
	var dirFdSt unix.Stat_t
	if err := unix.Fstat(int(dirFile.Fd()), &dirFdSt); err != nil {
		_ = dirFile.Close()
		return nil, fmt.Errorf("stat pool parent dir fd: %w", err)
	}
	if dirFdSt.Mode&unix.S_IFMT != unix.S_IFDIR {
		_ = dirFile.Close()
		return nil, fmt.Errorf("%w: pool parent path is not a directory", ErrInvalidConfig)
	}
	if err := unix.Flock(int(dirFile.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = dirFile.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf("%w: %w: %s", contract.ErrOwnerUnavailable, ErrOwnerLocked, realPath)
		}
		return nil, fmt.Errorf("flock pool parent directory: %w", err)
	}
	var dirPathSt unix.Stat_t
	if err := unix.Stat(dirPath, &dirPathSt); err != nil || dirFdSt.Dev != dirPathSt.Dev || dirFdSt.Ino != dirPathSt.Ino {
		_ = unix.Flock(int(dirFile.Fd()), unix.LOCK_UN)
		_ = dirFile.Close()
		return nil, fmt.Errorf("%w: %w: pool parent directory replaced during lock", contract.ErrOwnerUnavailable, ErrOwnerLocked)
	}
	return dirFile, nil
}

func verifySingleLinkIdentity(realPath string, fid fileIdentity) error {
	var st unix.Stat_t
	if err := unix.Stat(realPath, &st); err != nil {
		return fmt.Errorf("stat resolved pool database: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("%w: resolved path is not a regular file", ErrInvalidConfig)
	}
	if st.Nlink != 1 {
		return fmt.Errorf("%w: %s has link count %d", ErrHardlinkRejected, realPath, st.Nlink)
	}
	if uint64(st.Dev) != fid.dev || uint64(st.Ino) != fid.ino {
		return fmt.Errorf("%w: %w: pool database identity changed during open", contract.ErrOwnerUnavailable, ErrOwnerLocked)
	}
	return nil
}

func (l *ownerLock) verify() error {
	if l == nil {
		return ErrOwnerClosed
	}
	return verifySingleLinkIdentity(l.realPath, l.fid)
}

func (l *ownerLock) release() {
	if l == nil || l.released {
		return
	}
	l.released = true
	if l.sidecarLock != nil {
		_ = unix.Flock(int(l.sidecarLock.Fd()), unix.LOCK_UN)
		_ = l.sidecarLock.Close()
	}
	if l.primaryLock != nil {
		_ = unix.Flock(int(l.primaryLock.Fd()), unix.LOCK_UN)
		_ = l.primaryLock.Close()
	}
	activePoolMu.Lock()
	delete(activePoolInos, l.fid)
	activePoolMu.Unlock()
}
