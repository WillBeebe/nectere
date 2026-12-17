package agentlisten

import (
	"os"

	"golang.org/x/sys/unix"
)

func peerIsOwner(fd int) bool {
	cred, err := unix.GetsockoptUcred(fd, unix.SOL_SOCKET, unix.SO_PEERCRED)
	return err == nil && cred.Uid == uint32(os.Geteuid())
}
