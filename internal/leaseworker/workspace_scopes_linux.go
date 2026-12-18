//go:build linux

package leaseworker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"golang.org/x/sys/unix"
)

// workspaceBindings returns only the descriptors to pass to bubblewrap.
// The lock on the host root stays with the supervisor. With narrow scopes,
// even the parent directories of a granted file come from a private tmpfs.
func workspaceBindings(ctx context.Context, spec Spec, root *os.File) ([]string, []*os.File, error) {
	if err := spec.validateWorkspaceScopes(); err != nil {
		return nil, nil, err
	}
	var scopes []WorkspaceScope
	if spec.WorkspaceScopes == nil {
		if err := inspectWorkspace(ctx, spec); err != nil {
			return nil, nil, err
		}
		scopes = append(scopes, WorkspaceScope{"directory", spec.Workspace, "read"})
		for _, rel := range spec.WriteDirs {
			scopes = append(scopes, WorkspaceScope{"directory", filepath.Join(spec.Workspace, rel), "read_write"})
		}
	} else {
		scopes = *spec.WorkspaceScopes
	}

	var args []string
	if spec.blankWorkspace() {
		args = append(args, "--tmpfs", "/workspace")
	}
	var files []*os.File
	for _, scope := range scopes {
		f, err := openWorkspaceGrant(ctx, spec, root, scope)
		if err != nil {
			closeFiles(files)
			return nil, nil, fmt.Errorf("open workspace grant %q: %w", scope.Path, err)
		}
		bind := "--ro-bind-fd"
		if scope.Access == "read_write" {
			bind = "--bind-fd"
		}
		args = append(args, bind, strconv.Itoa(3+len(files)), spec.sandboxPath(scope))
		files = append(files, f)
	}
	if spec.blankWorkspace() {
		args = append(args, "--remount-ro", "/workspace")
	}
	return args, files, nil
}

func openWorkspaceGrant(ctx context.Context, spec Spec, root *os.File, scope WorkspaceScope) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(spec.Workspace, scope.Path)
	if err != nil {
		return nil, err
	}
	how := unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	}
	if scope.Kind != "file" {
		how.Flags |= unix.O_DIRECTORY
	}
	var fd int
	if rel == "." {
		// lockWorkspace has already opened every component with O_NOFOLLOW.
		fd, err = unix.FcntlInt(root.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	} else {
		fd, err = unix.Openat2(int(root.Fd()), rel, &how)
	}
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), scope.Path)
	if spec.WorkspaceScopes != nil {
		if err := inspectScopedGrant(ctx, scope, fd, &how); err != nil {
			file.Close()
			return nil, err
		}
	}
	return file, nil
}

func inspectScopedGrant(ctx context.Context, scope WorkspaceScope, fd int, how *unix.OpenHow) error {
	if scope.Access == "read_write" {
		executable, err := os.Executable()
		if err != nil {
			return err
		}
		if within(scope.Path, executable) {
			return errors.New("write grant contains the lease worker launcher")
		}
	}
	if scope.Kind == "file" {
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			return err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 {
			return errors.New("file scope requires a regular file with one link")
		}
		return nil
	}
	if scope.Kind == "repo" {
		git, err := unix.Openat2(fd, ".git", how)
		if err != nil {
			return fmt.Errorf("repo scope requires a local .git directory: %w", err)
		}
		unix.Close(git)
	}
	// Anchor traversal at the same directory descriptor used for the bind.
	// The final /. makes WalkDir inspect the directory, not the procfs link.
	return inspectTree(ctx, fmt.Sprintf("/proc/self/fd/%d/.", fd), nil, true)
}
