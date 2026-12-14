package activeconv

import (
	"fmt"
	"os"
	"strings"
)

const SourceLineLimit = 1500

// FileLengthAdvice is shared by the edit hook and workers that may run
// without host hooks. It never grants permission to change extra files.
func FileLengthAdvice() string {
	if strings.TrimSpace(os.Getenv("NECTERE_FILE_LENGTH_ADVISORIES")) == "0" {
		return ""
	}
	return fmt.Sprintf("If your edit grows a hand-written production source file to %d lines or more, try one cleanup pass within the task and your owned paths. Remove duplication or extract one cohesive unit, preserve behavior and run focused tests. If unsafe or already attempted, move on. This is a soft limit.", SourceLineLimit)
}
