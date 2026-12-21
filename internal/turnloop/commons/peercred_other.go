//go:build !linux && !darwin && !freebsd

package commons

import (
	"fmt"
	"net"
)

// PeerCredentials captures OS-verified local Unix socket peer identity.
type PeerCredentials struct {
	UID      uint32
	GID      uint32
	PID      int32
	Verified bool
}

func extractUnixPeerCreds(net.Conn) (PeerCredentials, error) {
	return PeerCredentials{}, fmt.Errorf("%w: OS peer credential extraction unsupported", ErrPeerUnauthorized)
}
