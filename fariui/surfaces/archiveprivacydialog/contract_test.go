package archiveprivacydialog

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestManifestAndPlan(t *testing.T) {
	targets, err := faribuild.LoadManifest(faribuild.ManifestName)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0].ABI != "fari.html/3" {
		t.Fatalf("unexpected manifest targets: %+v", targets)
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatal(err)
	}
	if FariTarget != "go_html" || FariABI != "fari.html/3" || FariProfile != "surface-v3" {
		t.Fatalf("unexpected constants: %s %s %s", FariTarget, FariABI, FariProfile)
	}
	var plan struct {
		ABI, Profile, Entry string
	}
	if err := json.Unmarshal([]byte(PlanJSON()), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_privacy_dialog" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderPrivacyDialogAndValidation(t *testing.T) {
	raw, err := json.Marshal(map[string]any{
		"open":            true,
		"dialog_label":    "Privacy and redaction policy",
		"title":           "Archive Privacy Policy",
		"has_subtitle":    true,
		"subtitle":        "How published runs protect local paths and tokens.",
		"close_label":     "Close privacy notice",
		"close_text":      "×",
		"has_reason":      true,
		"reason_title":    "Share preview mode",
		"reason_body":     "Artifacts, blackboard records, and transcripts stay disabled.",
		"has_footer_note": true,
		"footer_note":     "Policy applied fail-closed before serving static shards.",
		"ack_label":       "Got it",
		"topics": []map[string]any{
			{"key": "t_redaction", "title": "Secret Redaction", "summary": "Credentials and tokens are scrubbed prior to storage.", "highlighted": true, "has_jump": true, "jump_label": "Review redaction"},
			{"key": "t_paths", "title": "Workspace Paths", "summary": "Home directories are normalized to workspace tokens.", "highlighted": false, "has_jump": false, "jump_label": "Jump"},
			{"key": "t_artifacts", "title": "Artifact Gate", "summary": "Artifact downloads require explicit viewer authorization.", "highlighted": false, "has_jump": true, "jump_label": "View gate"},
			{"key": "t_transcripts", "title": "Transcripts", "summary": "Session transcripts remain hidden during public previews.", "highlighted": false, "has_jump": false, "jump_label": "Jump"},
			{"key": "t_blackboard", "title": "Blackboard", "summary": "Internal blackboard notes are suppressed in team preview.", "highlighted": false, "has_jump": false, "jump_label": "Jump"},
			{"key": "t_links", "title": "Route Safety", "summary": "Only allowlisted relative and HTTPS routes are resolved.", "highlighted": false, "has_jump": false, "jump_label": "Jump"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := DecodeModel(raw)
	if err != nil {
		t.Fatalf("DecodeModel: %v", err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatalf("Render(open): %v", err)
	}
	for _, want := range []string{
		`<dialog class="modal-dialog archive-privacy-dialog"`,
		`data-fari-modal="true"`,
		`<svg width="20" height="20" viewBox="0 0 24 24" aria-hidden="true" focusable="false"`,
		`class="archive-privacy-reason"`,
		`class="archive-privacy-col active"`,
		`Review redaction`,
		`Route Safety`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("open dialog HTML missing %q\n%s", want, frame.HTML)
		}
	}
	// Dialog dismiss (0) + Close button (1) + 2 jump buttons (2,3) + Ack button (4) = 5 bindings.
	if len(frame.Bindings) != 5 {
		t.Fatalf("expected 5 bindings, got %+v", frame.Bindings)
	}
	if frame.Bindings[0].Event != "dismiss" || frame.Bindings[0].Intent.Tag() != IntentTagDismiss {
		t.Errorf("expected leading dismiss binding on dialog, got %+v", frame.Bindings[0])
	}
	if topicKey, ok := frame.Bindings[2].Intent.SelectTopicTopicKey(); !ok || topicKey != "t_redaction" {
		t.Errorf("expected t_redaction jump intent, got %+v", frame.Bindings[2].Intent)
	}

	// Closed state emits only dialog root with dismiss binding.
	closedRaw, _ := json.Marshal(map[string]any{
		"open": false, "dialog_label": "Privacy policy", "title": "Policy", "has_subtitle": false, "subtitle": "",
		"close_label": "Close", "close_text": "x", "has_reason": false, "reason_title": "", "reason_body": "",
		"topics": []any{}, "has_footer_note": false, "footer_note": "", "ack_label": "Ok",
	})
	cm, err := DecodeModel(closedRaw)
	if err != nil {
		t.Fatalf("DecodeModel(closed): %v", err)
	}
	cFrame, err := Render(cm)
	if err != nil {
		t.Fatalf("Render(closed): %v", err)
	}
	if strings.Contains(cFrame.HTML, `archive-privacy-grid`) {
		t.Errorf("closed dialog must not render topic grid: %s", cFrame.HTML)
	}
	if len(cFrame.Bindings) != 1 || cFrame.Bindings[0].Event != "dismiss" {
		t.Fatalf("expected single dismiss binding when closed, got %+v", cFrame.Bindings)
	}

	// Exception: duplicate topic keys fail Render.
	dupRaw, _ := json.Marshal(map[string]any{
		"open": true, "dialog_label": "Privacy policy", "title": "Policy", "has_subtitle": false, "subtitle": "",
		"close_label": "Close", "close_text": "x", "has_reason": false, "reason_title": "", "reason_body": "",
		"has_footer_note": false, "footer_note": "", "ack_label": "Ok",
		"topics": []map[string]any{
			{"key": "dup", "title": "A", "summary": "First", "highlighted": false, "has_jump": false, "jump_label": "Jump"},
			{"key": "dup", "title": "B", "summary": "Second", "highlighted": false, "has_jump": false, "jump_label": "Jump"},
		},
	})
	dm, err := DecodeModel(dupRaw)
	if err != nil {
		t.Fatalf("DecodeModel(dup): %v", err)
	}
	if _, err := Render(dm); err == nil {
		t.Fatal("expected duplicate topic key rejection")
	}
}
