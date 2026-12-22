package engine

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestExtractAccordVote(t *testing.T) {
	options := []string{"approve", "revise"}

	tests := []struct {
		name      string
		output    string
		options   []string
		wantVote  string
		wantVeto  string
		wantErr   bool
		wantInErr string
	}{
		{
			name:     "valid_approve",
			output:   "ACCORD_VOTE: approve\nAll checks passed.",
			options:  options,
			wantVote: "approve",
		},
		{
			name:     "valid_approve_crlf_trailing_spaces",
			output:   "  ACCORD_VOTE: approve   \r\nAll checks passed.",
			options:  options,
			wantVote: "approve",
		},
		{
			name:     "valid_revise_bold_case_insensitive",
			output:   "**ACCORD_VOTE**: REVISE\n**ACCORD_VETO**: Approve",
			options:  options,
			wantVote: "revise",
			wantVeto: "approve",
		},
		{
			name:     "verdict_pass_fallback_when_accord_vote_omitted",
			output:   "VERDICT: PASS\nLooks good.",
			options:  options,
			wantVote: "approve",
		},
		{
			name:     "verdict_needs_revision_fallback_when_accord_vote_omitted",
			output:   "VERDICT: NEEDS_REVISION\nMissing tests.",
			options:  options,
			wantVote: "revise",
		},
		{
			name:      "empty_output_fails_closed",
			output:    "",
			options:   options,
			wantErr:   true,
			wantInErr: "missing ACCORD_VOTE",
		},
		{
			name:      "prose_without_vote_or_verdict_fails_closed",
			output:    "Everything looks fine to me.",
			options:   options,
			wantErr:   true,
			wantInErr: "missing ACCORD_VOTE",
		},
		{
			name:      "unknown_option_fails_closed",
			output:    "ACCORD_VOTE: ship_it",
			options:   options,
			wantErr:   true,
			wantInErr: "invalid ACCORD_VOTE",
		},
		{
			name:      "empty_accord_vote_value_fails_closed",
			output:    "ACCORD_VOTE:   \nDetails.",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "empty_accord_vote_before_valid_option_word_fails_closed",
			output:    "ACCORD_VOTE:   \nApprove? No, blocked.",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "empty_accord_veto_before_valid_option_word_fails_closed",
			output:    "ACCORD_VOTE: revise\nACCORD_VETO:   \nApprove? No, blocked.",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VETO",
		},
		{
			name:      "ambiguous_slash_accord_vote_fails_closed",
			output:    "ACCORD_VOTE: approve/revise",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "trailing_punctuation_accord_vote_fails_closed",
			output:    "ACCORD_VOTE: approve???",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "trailing_prose_on_accord_vote_line_fails_closed",
			output:    "ACCORD_VOTE: approve or revise",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "ambiguous_accord_veto_fails_closed",
			output:    "ACCORD_VOTE: revise\nACCORD_VETO: approve/revise",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VETO",
		},
		{
			name:      "malformed_first_vote_line_before_valid_line_fails_closed",
			output:    "ACCORD_VOTE: ???\nACCORD_VOTE: approve",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "valid_first_vote_line_before_malformed_line_fails_closed",
			output:    "ACCORD_VOTE: approve\nACCORD_VOTE: ???",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "conflicting_accord_vote_lines_fails_closed",
			output:    "ACCORD_VOTE: approve\nACCORD_VOTE: revise",
			options:   options,
			wantErr:   true,
			wantInErr: "conflicting ACCORD_VOTE",
		},
		{
			name:      "malformed_first_veto_line_before_valid_line_fails_closed",
			output:    "ACCORD_VOTE: revise\nACCORD_VETO: ???\nACCORD_VETO: approve",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VETO",
		},
		{
			name:      "invalid_accord_veto_fails_closed",
			output:    "ACCORD_VOTE: revise\nACCORD_VETO: unknown",
			options:   options,
			wantErr:   true,
			wantInErr: "invalid ACCORD_VETO",
		},
		{
			name:      "unparseable_accord_vote_value_fails_closed",
			output:    "ACCORD_VOTE: ???",
			options:   options,
			wantErr:   true,
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "invalid_accord_vote_does_not_fallback_to_verdict_pass",
			output:    "ACCORD_VOTE: bogus\nVERDICT: PASS",
			options:   options,
			wantErr:   true,
			wantInErr: "invalid ACCORD_VOTE",
		},
		{
			name:      "ambiguous_verdict_fallback_fails_closed",
			output:    "VERDICT: PASS\nVERDICT: NEEDS_REVISION",
			options:   options,
			wantErr:   true,
			wantInErr: "ambiguous VERDICT",
		},
		{
			name:      "empty_options_fails_closed",
			output:    "ACCORD_VOTE: approve",
			options:   nil,
			wantErr:   true,
			wantInErr: "invalid ACCORD_VOTE",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vote, veto, err := extractAccordVote(tc.output, tc.options)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("extractAccordVote() err = nil, want error (got vote=%q veto=%q)", vote, veto)
				}
				if vote != "" {
					t.Fatalf("extractAccordVote() vote = %q on error, want empty", vote)
				}
				if veto != "" {
					t.Fatalf("extractAccordVote() veto = %q on error, want empty", veto)
				}
				if tc.wantInErr != "" && !strings.Contains(err.Error(), tc.wantInErr) {
					t.Fatalf("extractAccordVote() err = %q, want substring %q", err.Error(), tc.wantInErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("extractAccordVote() unexpected error: %v", err)
			}
			if vote != tc.wantVote || veto != tc.wantVeto {
				t.Fatalf("extractAccordVote() = (%q, %q), want (%q, %q)", vote, veto, tc.wantVote, tc.wantVeto)
			}
		})
	}
}

func TestTryResolveGate_FailClosedOnMissingOrMalformedAccordVote(t *testing.T) {
	for _, tc := range []struct {
		name      string
		voterOut  string
		wantInErr string
	}{
		{
			name:      "missing_vote",
			voterOut:  "No structured vote emitted.",
			wantInErr: "missing ACCORD_VOTE",
		},
		{
			name:      "malformed_vote",
			voterOut:  "ACCORD_VOTE: ???",
			wantInErr: "malformed ACCORD_VOTE",
		},
		{
			name:      "invalid_option",
			voterOut:  "ACCORD_VOTE: unknown_option",
			wantInErr: "invalid ACCORD_VOTE",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls := newMockLS()
			voterOut := tc.voterOut
			ls.onSend = func(p lsclient.SendMessageParams) {
				ls.mu.Lock()
				ls.replies[p.CascadeID] = voterOut
				ls.mu.Unlock()
			}
			mgr, _ := newTestEngineMgr(t, ls, false)
			final := runTestYAML(t, mgr, `
version: 1
name: accord-fail-closed-test
gates:
  - id: review_accord
    voters: [rev_a]
    options: [approve, revise]
    quorum: 1
nodes:
  - id: rev_a
    model: Gemini Pro
    prompt: "Review deliverable"
  - id: approved_branch
    depends_on: [rev_a]
    gate_dependencies: [{gate: review_accord, required_phase: decided, option: approve}]
    model: Gemini Pro
    prompt: "Approved"
  - id: revise_branch
    depends_on: [rev_a]
    gate_dependencies: [{gate: review_accord, required_phase: decided, option: revise}]
    model: Gemini Pro
    prompt: "Revise"
`, nil)
			gs := final.Gates["review_accord"]
			engReq(t, gs != nil && gs.Status == "failed", "gate=%+v, want failed", gs)
			engReq(t, gs.WinningOption == "", "gate WinningOption=%q, want empty", gs.WinningOption)
			engReq(t, strings.Contains(gs.Error, tc.wantInErr), "gate Error=%q, want %q", gs.Error, tc.wantInErr)
			engReq(t, final.Nodes["approved_branch"].Status == NodeStatusSkipped, "approved_branch=%s, want skipped", final.Nodes["approved_branch"].Status)
			engReq(t, final.Nodes["revise_branch"].Status == NodeStatusSkipped, "revise_branch=%s, want skipped", final.Nodes["revise_branch"].Status)
		})
	}
}
