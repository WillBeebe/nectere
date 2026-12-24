generator fail_cnt
    kind int_range
    output Int64
    min_int 0
    max_int 12
end

property backoff_capped
    forall fc: Int64 from fail_cnt
    invariant backoff_capped_ok(fc)
    max_cases 12
    shrink_max_steps 4
end

scenario api_policy_boundaries
    entry is_valid_chunk
    seed 42
    event at 0ms call "fari"
    assert all_ok api_policy_boundaries_ok() == true "chunk, backoff, worker gate, payload estimate, cache invalidation, and freshness pass"
end
