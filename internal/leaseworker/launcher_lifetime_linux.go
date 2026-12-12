//go:build linux

package leaseworker

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Pass the pidfd itself with SCM_RIGHTS. The coordinator may exit while the
// service is queued, so opening a numeric PID in the service is insufficient.
func coordinatorSocket() (input, keepalive *os.File, err error) {
	pidfd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		return nil, nil, fmt.Errorf("pin lease coordinator: %w", err)
	}
	defer unix.Close(pidfd)
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	input = os.NewFile(uintptr(pair[0]), "lease-service-input")
	keepalive = os.NewFile(uintptr(pair[1]), "lease-coordinator")
	if err := unix.Sendmsg(pair[1], []byte{1}, unix.UnixRights(pidfd), nil, unix.MSG_NOSIGNAL); err != nil {
		input.Close()
		keepalive.Close()
		return nil, nil, err
	}
	return input, keepalive, nil
}

func receiveCoordinator(socket int) (int, error) {
	peer, err := unix.GetsockoptUcred(socket, unix.SOL_SOCKET, unix.SO_PEERCRED)
	if err != nil {
		return -1, fmt.Errorf("expected a forwarded Unix control socket: %w", err)
	}
	if peer.Uid != uint32(os.Geteuid()) || peer.Pid <= 0 {
		return -1, errors.New("coordinator identity unavailable in the service PID namespace")
	}
	var marker [1]byte
	control := make([]byte, unix.CmsgSpace(4))
	n, oob, flags, _, err := unix.Recvmsg(socket, marker[:], control, unix.MSG_CMSG_CLOEXEC)
	if err != nil {
		return -1, err
	}
	messages, err := unix.ParseSocketControlMessage(control[:oob])
	if err != nil {
		return -1, err
	}
	var rights []int
	for _, m := range messages {
		if m.Header.Level == unix.SOL_SOCKET && m.Header.Type == unix.SCM_RIGHTS {
			fds, err := unix.ParseUnixRights(&m)
			if err != nil {
				for _, fd := range rights {
					unix.Close(fd)
				}
				return -1, err
			}
			rights = append(rights, fds...)
		}
	}
	if n != 1 || marker[0] != 1 || flags&unix.MSG_CTRUNC != 0 || len(rights) != 1 {
		for _, fd := range rights {
			unix.Close(fd)
		}
		return -1, errors.New("missing or invalid lease coordinator pidfd")
	}
	fd := rights[0]
	// pidfd_send_signal also verifies the descriptor type. fdinfo reports
	// the pinned task's PID in our procfs view, or -1 after it is reaped.
	if err := unix.PidfdSendSignal(fd, 0, nil, 0); err != nil {
		unix.Close(fd)
		return -1, fmt.Errorf("coordinator unavailable: %w", err)
	}
	info, err := os.ReadFile("/proc/self/fdinfo/" + strconv.Itoa(fd))
	if err != nil || !strings.Contains("\n"+string(info), fmt.Sprintf("\nPid:\t%d\n", peer.Pid)) {
		unix.Close(fd)
		return -1, errors.New("coordinator pidfd does not match the control socket peer")
	}
	return fd, nil
}

func watchCoordinator(socket, pidfd int, cancel func()) (func(), error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	fds := []unix.PollFd{
		{Fd: int32(pidfd), Events: unix.POLLIN},
		{Fd: int32(socket), Events: unix.POLLIN | unix.POLLRDHUP},
		{Fd: int32(r.Fd()), Events: unix.POLLIN},
	}
	// Catch a death during activation before the worker can start.
	n, err := unix.Poll(fds, 0)
	if n != 0 || err != nil {
		r.Close()
		w.Close()
		return nil, errors.New("lease coordinator unavailable before worker launch")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			_, err := unix.Poll(fds, -1)
			if !errors.Is(err, unix.EINTR) {
				break
			}
		}
		if fds[2].Revents == 0 {
			cancel()
		}
	}()
	return func() {
		w.Close()
		<-done
		r.Close()
	}, nil
}
