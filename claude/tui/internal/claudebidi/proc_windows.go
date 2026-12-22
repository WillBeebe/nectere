//go:build windows

package claudebidi

import (
	"os"
	"os/exec"
)

func configureProcAttr(cmd *exec.Cmd) {
	// Minimal Windows spawn: POSIX process-group isolation (Setpgid) is not supported.
}

func (s *BidiSession) interruptProcessGroup() {
	if s == nil || s.cmd == nil || s.cmd.Process == nil {
		return
	}
	_ = s.cmd.Process.Signal(os.Interrupt)
}

func (s *BidiSession) termProcessGroup() {
	if s == nil || s.cmd == nil || s.cmd.Process == nil {
		return
	}
	_ = s.cmd.Process.Kill()
}

func (s *BidiSession) killProcessGroup() {
	if s == nil || s.cmd == nil || s.cmd.Process == nil {
		return
	}
	_ = s.cmd.Process.Kill()
}
