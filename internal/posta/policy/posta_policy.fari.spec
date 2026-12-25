generator gen_attempts
    kind int_range
    output Int64
    min_int -2
    max_int 16
end

generator gen_jitter_bps
    kind int_range
    output Int64
    min_int -5000
    max_int 5000
end

generator gen_contact_queued
    kind int_range
    output Int64
    min_int -2
    max_int 105
end

property backoff_bounded_and_stops_at_expiry
    forall attempt: Int64 from gen_attempts
    forall jitter: Int64 from gen_jitter_bps
    max_cases 48
    shrink_max_steps 8
    expect prop_backoff_bounded_and_stops_at_expiry(attempt, jitter) == true
end

property quota_reserved_headroom_enforced
    forall q: Int64 from gen_contact_queued
    max_cases 48
    shrink_max_steps 8
    expect prop_quota_headroom_invariant(q) == true
end

scenario posta_policy_invariants
    entry spec_posta_policy_smoke
    seed 42
    given tick 1
    at 0ms spec_posta_policy_smoke
    expect smoke_ok spec_posta_policy_smoke(tick) == true "baseline admission, expiry, reply eligibility, and outbox rules pass"
    expect quota_normal_limit spec_quota_reserved(false, 89, 899) == true "normal invitation allowed just below reserved headroom"
    expect quota_normal_blocked spec_quota_reserved(false, 90, 500) == false "normal invitation blocked when entering per-contact reserved headroom"
    expect quota_rr_allowed spec_quota_reserved(true, 99, 999) == true "receipt/refusal allowed inside reserved headroom up to cap"
    expect quota_rr_full spec_quota_reserved(true, 100, 999) == false "receipt/refusal blocked at full cap"
    expect backoff_min spec_backoff_delay(1, 1000, 10000, 0) == 60 "attempt 1 starts at 60s (1m)"
    expect backoff_max spec_backoff_delay(10, 1000, 10000, 2500) == 3600 "backoff caps at 3600s (1h) even with positive jitter"
    expect backoff_stop_expiry spec_backoff_delay(1, 1000, 1050, 0) == -1 "backoff stops when next retry would pass expiry"
    expect route_reproduce spec_profile_route_is("reproduce.v1", "verify", false, "speculum_verify") == true "reproduce.v1 verify routes to speculum_verify"
    expect route_legacy spec_profile_route_is("", "review", false, "manual_legacy") == true "unprofiled invitation stays manual_legacy"
    expect route_unknown spec_profile_route_is("reproduce.v2", "verify", false, "reject") == true "unknown profile version rejected"
    expect route_no_auto_resp spec_profile_route_is("response.v1", "handoff", true, "reject") == true "response.v1 forbids auto-response"
    expect trust_revoked spec_key_trust_is("open", "sender", "active", true, 10, true, "require_repin") == true "revoked key requires out-of-band repin"
    expect trust_stale spec_key_trust_is("open", "sender", "active", false, 500, true, "needs_trust_refresh") == true "stale trust blocks sensitive open"
    expect trust_retired_late spec_key_trust_is("deposit", "sender", "retired", false, 10, true, "require_reissue") == true "late arrival on retired sender key requires reissue"
    expect trust_retired_prior spec_key_trust_is("open", "sender", "retired", false, 10, true, "allow") == true "request verified before cutoff remains usable on fresh trust"
    expect admit_disabled spec_admission_outcome_is(false, 2048, false, false, 1100, 87400, "deny", "feature_disabled") == true "feature disabled denies admission"
    expect admit_oversize spec_admission_outcome_is(true, 65537, false, false, 1100, 87400, "deny", "envelope_too_large") == true "64 KiB + 1 envelope rejected"
    expect admit_idempotent spec_admission_outcome_is(true, 2048, true, true, 1100, 87400, "existing_receipt", "idempotent_duplicate") == true "same ID and digest returns existing receipt"
    expect admit_conflict spec_admission_outcome_is(true, 2048, true, false, 1100, 87400, "deny", "id_digest_conflict") == true "same ID with different digest is conflict"
    expect reply_addressed spec_reply_ok("compute.v1", "bob", "bob", 5000, 4000, false) == true "addressed peer within expiry can reply"
    expect reply_unaddressed spec_reply_ok("compute.v1", "bob", "eve", 5000, 4000, false) == false "unaddressed peer cannot reply"
    expect reply_no_extend spec_reply_ok("compute.v1", "bob", "bob", 5000, 6000, false) == false "reply cannot extend parent expiry"
    expect reply_no_auto_resp spec_reply_ok("response.v1", "bob", "bob", 5000, 4000, true) == false "cannot auto-respond to response.v1"
    expect cas_open_ok spec_cas_transition_ok("received", "opened_review", 0, 0, true) == true "human open from received succeeds on matching revision"
    expect cas_open_stale spec_cas_transition_ok("received", "opened_review", 0, 1, true) == false "stale CAS revision fails"
    expect cas_worker_blocked spec_cas_transition_ok("received", "opened_review", 0, 0, false) == false "non-human actor cannot open invitation"
    expect cas_skip_open spec_cas_transition_ok("received", "accepted_live", 0, 0, true) == false "cannot accept directly from received without opening"
    expect cas_defer_ok spec_cas_transition_ok("received", "deferred", 0, 0, true) == true "human may defer without opening"
    expect cas_defer_skip_live spec_cas_transition_ok("deferred", "accepted_live", 1, 1, true) == false "deferral cannot bypass opening before live acceptance"
    expect cas_defer_skip_offline spec_cas_transition_ok("deferred", "accepted_offline", 1, 1, true) == false "deferral cannot bypass opening before offline acceptance"
    expect cas_defer_skip_counter spec_cas_transition_ok("deferred", "countered", 1, 1, true) == false "deferral cannot bypass opening before a counterproposal"
    expect cas_defer_reopen spec_cas_transition_ok("deferred", "opened_review", 1, 1, true) == true "deferred invitation can be opened"
    expect cas_opened_accept spec_cas_transition_ok("opened_review", "accepted_live", 2, 2, true) == true "opened invitation can be accepted"
end
