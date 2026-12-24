generator token_samples
  kind int_range
  output Int64
  min_int -10
  max_int 200000
end

property align_up_invariant
  forall v: Int64 from token_samples
  invariant f5_prop_align_up_monotone(v)
  max_cases 32
  shrink_max_steps 8
end

property log_bucket_invariant
  forall tok: Int64 from token_samples
  invariant f5_prop_log_bucket_bounds(tok)
  max_cases 32
  shrink_max_steps 8
end

property budget_add_invariant
  forall a: Int64 from token_samples
  invariant f5_prop_budget_add_reversible(a)
  max_cases 32
  shrink_max_steps 8
end

scenario ce_core_checks
  entry f5_scenario_cecore_smoke
  seed 42
  event at 0ms call 0
  assert smoke_pass f5_scenario_cecore_smoke(0) == true "ce_app bucket, exp, horizon, and align invariants hold"
end

scenario ce_budget_checks
  entry f5_scenario_cebudget_smoke
  seed 42
  event at 0ms call 0
  assert smoke_pass f5_scenario_cebudget_smoke(0) == true "ce_app budget rank, normal_inv_cdf, percentile, and holm invariants hold"
end

scenario ce_exp_checks
  entry f5_exp_spec_smoke
  seed 42
  event at 0ms call 0
  assert smoke_pass f5_exp_spec_smoke(0) == true "fixtures, replay plan, adherence, simulation, paired contrast, and power validation pass"
end

generator gen_arm_mask
  kind int_range
  output Int64
  min_int 0
  max_int 7
end

property arm_mask_bits_range
  forall m: Int64 from gen_arm_mask
  invariant f5_exp_prop_arm_mask_bits(m)
  max_cases 8
  shrink_max_steps 4
end


scenario ce_budget_w4_checks
  entry f5_w4_budget_spec_smoke
  seed 42
  event at 0ms call 0
  assert smoke_pass f5_w4_budget_spec_smoke(0) == true "budget graph borrow check, settlement, completion, and subtree closure pass"
end
