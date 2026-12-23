generator pct_samples
  kind int_range
  output Int64
  min_int -50
  max_int 250
end

generator count_samples
  kind int_range
  output Int64
  min_int 1
  max_int 5000
end

property clamp_pct_bounds
  forall v: Int64 from pct_samples
  invariant f5_prop_clamp_pct_bounds(v)
  max_cases 32
  shrink_max_steps 8
end

property srm_balanced_zero
  forall n: Int64 from count_samples
  invariant f5_prop_srm_balanced_zero(n)
  max_cases 32
  shrink_max_steps 8
end

scenario decisions_core_checks
  entry f5_scenario_decisions_smoke
  seed 42
  event at 0ms call 0
  assert smoke_pass f5_scenario_decisions_smoke(0) == true "decisions_app erfc, srm, msprt, bandit, and label invariants hold"
end
