package server

import (
	"bytes"
	"fmt"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/memberfilter"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/stylepicker"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/tasklinks"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/themepicker"
)

// Link the static plans into the module that consumes them, for both live
// assets and production bundles. The bundle ETag covers both code and plans.
// These are compiler constants. No swarm or request data enters this script.
func linkAppModule(buf *bytes.Buffer, name string, src []byte) {
	fmt.Fprintf(buf, "\n/* --- %s --- */\n", filepath.Base(name))
	if name == "assets/js/05_fari_controls.js" {
		fmt.Fprintf(buf, "window.__nectere.fariControlPlans = Object.freeze({member_filter:%s,style_picker:%s,theme_picker:%s});\n",
			memberfilter.PlanJSON(), stylepicker.PlanJSON(), themepicker.PlanJSON())
		fmt.Fprintf(buf, "window.__nectere.fariTaskLinksPlan = %s;\n", tasklinks.PlanJSON())
	}
	buf.Write(src)
	if len(src) == 0 || src[len(src)-1] != '\n' {
		buf.WriteByte('\n')
	}
}
