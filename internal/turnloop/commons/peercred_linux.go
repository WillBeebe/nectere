//go:build linux

package commons

import (
	"fmt"
	"net"

	"golang.org/x/sys/unix"
)

// PeerCredentials captures OS-verified local Unix socket peer identity.
type PeerCredentials struct {
	UID      uint32
	GID      uint32
	PID      int32
	Verified bool
}

func extractUnixPeerCreds(c net.Conn) (PeerCredentials, error) {
	uc, ok := c.(*net.UnixConn)
	if !ok {
		return PeerCredentials{}, fmt.Errorf("%w: connection is not a Unix domain socket", ErrPeerUnauthorized)
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return PeerCredentials{}, fmt.Errorf("%w: syscall conn: %v", ErrPeerUnauthorized, err)
	}
	var (
		ucred  *unix.Ucred
		ctlErr error
	)
	if err := raw.Control(func(fd uintptr) {
		ucred, ctlErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return PeerCredentials{}, fmt.Errorf("%w: raw control: %v", ErrPeerUnauthorized, err)
	}
	if ctlErr != nil {
		return PeerCredentials{}, fmt.Errorf("%w: SO_PEERCRED: %v", ErrPeerUnauthorized, ctlErr)
	}
	return PeerCredentials{
		UID:      ucred.Uid,
		GID:      ucred.Gid,
		PID:      ucred.Pid,
		Verified: true,
	}, nil
}
