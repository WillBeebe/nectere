package comlinkbridge

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

func TestRemoteModelGuideBinding(t *testing.T) {
	model := lsclient.ResolvedModel{Enum: "review-specialist"}
	op := remoteOpMessage{Purpose: "Review code"}
	if inboundGuide(op, model, false).Allowed {
		t.Fatal("writable assignment reached read-only specialist")
	}
	initial := modelguide.Evaluate(model.Enum, modelguide.Work{Role: "review", Tier: "complex", ReadOnly: true})
	dispatchGuide(&op, initial)
	if got := inboundGuide(op, model, true); got != initial {
		t.Fatalf("remote review %+v", got)
	}
	if inboundGuide(op, model, false).Allowed {
		t.Fatal("wire role widened writable scope")
	}
	op.GuideDigest = "wrong"
	if inboundGuide(op, model, true).Allowed {
		t.Fatal("peer with different guide accepted")
	}
}

func TestRemoteGuideAliasUsesResolvedBrief(t *testing.T) {
	op := remoteOpMessage{ModelRequested: "pro-next"}
	work := modelguide.Work{Role: "implement", Tier: "standard"}
	a := modelguide.Evaluate(op.ModelRequested, work)
	dispatchGuide(&op, a)
	got := inboundGuide(op, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false)
	if !got.Allowed || got != modelguide.Evaluate("pro", work) || got.Model == a.Model {
		t.Fatalf("incorrect actual model guide: %+v", got)
	}
	if inboundGuide(op, lsclient.ResolvedModel{Enum: "review-specialist"}, false).Allowed {
		t.Fatal("a fallback bypassed the actual guide")
	}
}
