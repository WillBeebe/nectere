package server

import (
	"bytes"
	"fmt"
	"path/filepath"

	"github.com/WillBeebe/nectere/internal/server/surfaces/boardfilter"
	"github.com/WillBeebe/nectere/internal/server/surfaces/memberfilter"
	"github.com/WillBeebe/nectere/internal/server/surfaces/notefilter"
	"github.com/WillBeebe/nectere/internal/server/surfaces/stylepicker"
)

// Link the static plans into the module that consumes them, for both live
// assets and production bundles. The bundle ETag covers both code and plans.
// These are compiler constants. No swarm or request data enters this script.
func linkAppModule(buf *bytes.Buffer, name string, src []byte) {
	fmt.Fprintf(buf, "\n/* --- %s --- */\n", filepath.Base(name))
	if name == "assets/js/05_fari_controls.js" {
		fmt.Fprintf(buf, "window.__nectere.fariControlPlans = Object.freeze({board_filter:%s,member_filter:%s,note_filter:%s,style_picker:%s});\n",
			boardfilter.PlanJSON(), memberfilter.PlanJSON(), notefilter.PlanJSON(), stylepicker.PlanJSON())
	}
	buf.Write(src)
	if len(src) == 0 || src[len(src)-1] != '\n' {
		buf.WriteByte('\n')
	}
}
