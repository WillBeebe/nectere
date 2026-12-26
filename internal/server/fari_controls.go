package server

import (
	"bytes"
	"fmt"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/fariui/surfaces/bgtexture"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/bgtheme"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/iconpack"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/scalepicker"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/memberfilter"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/stylepicker"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/tasklinks"
)

// Link the static plans into the module that consumes them, for both live
// assets and production bundles. The bundle ETag covers both code and plans.
// These are compiler constants. No swarm or request data enters this script.
func linkAppModule(buf *bytes.Buffer, name string, src []byte) {
	fmt.Fprintf(buf, "\n/* --- %s --- */\n", filepath.Base(name))
	if name == "assets/js/05_fari_controls.js" {
		fmt.Fprintf(buf, "window.__nectere.fariControlPlans = Object.freeze({member_filter:%s,style_picker:%s,icon_pack:%s,bg_theme:%s,bg_texture:%s,scale_picker:%s});\n",
			memberfilter.PlanJSON(), stylepicker.PlanJSON(), iconpack.PlanJSON(), bgtheme.PlanJSON(), bgtexture.PlanJSON(), scalepicker.PlanJSON())
		fmt.Fprintf(buf, "window.__nectere.fariTaskLinksPlan = %s;\n", tasklinks.PlanJSON())
	}
	buf.Write(src)
	if len(src) == 0 || src[len(src)-1] != '\n' {
		buf.WriteByte('\n')
	}
}
