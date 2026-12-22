//go:build !windows

package claudebidi

import (
	"errors"
	"os/exec"
	"syscall"
)

func configureProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func (s *BidiSession) signalProcessGroup(sig syscall.Signal) {
	if s == nil || s.cmd == nil || s.cmd.Process == nil || s.cmd.Process.Pid <= 0 {
		return
	}
	pid := s.cmd.Process.Pid
	if err := syscall.Kill(-pid, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
		_ = s.cmd.Process.Signal(sig)
	}
}

func (s *BidiSession) interruptProcessGroup() {
	s.signalProcessGroup(syscall.SIGINT)
}

func (s *BidiSession) termProcessGroup() {
	s.signalProcessGroup(syscall.SIGTERM)
}

func (s *BidiSession) killProcessGroup() {
	s.signalProcessGroup(syscall.SIGKILL)
}
