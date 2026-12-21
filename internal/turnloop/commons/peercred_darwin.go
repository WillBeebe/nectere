//go:build darwin || freebsd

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
		xucred *unix.Xucred
		ctlErr error
	)
	if err := raw.Control(func(fd uintptr) {
		xucred, ctlErr = unix.GetsockoptXucred(int(fd), unix.SOL_LOCAL, unix.LOCAL_PEERCRED)
	}); err != nil {
		return PeerCredentials{}, fmt.Errorf("%w: raw control: %v", ErrPeerUnauthorized, err)
	}
	if ctlErr != nil {
		return PeerCredentials{}, fmt.Errorf("%w: LOCAL_PEERCRED: %v", ErrPeerUnauthorized, ctlErr)
	}
	var gid uint32
	if len(xucred.Groups) > 0 {
		gid = xucred.Groups[0]
	}
	return PeerCredentials{
		UID:      xucred.Uid,
		GID:      gid,
		Verified: true,
	}, nil
}
