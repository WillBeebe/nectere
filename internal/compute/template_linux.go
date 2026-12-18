//go:build linux

package compute

import "golang.org/x/sys/unix"

// Resolve each scoped entry relative to its pinned parent on the same mount.
func openScopedEntry(parent int, name string, flags int) (int, error) {
	return unix.Openat2(parent, name, &unix.OpenHow{
		Flags: uint64(flags), Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
}
