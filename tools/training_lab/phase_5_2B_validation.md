# NEXUS Phase 5.2B — Objective Implementation & ML Dataset Enhancement

## 1. Formulation B Implemented
- `crates/nexus-simulator/src/scenarios.rs` now computes:
  $$J = 0.5 \cdot \text{norm\_makespan} + 0.3 \cdot \text{norm\_avg\_completion} + 0.2 \cdot \text{norm\_avg\_wait}$$
- Added `PreSchedulingFeatures` (16 workload/cluster/contention features) computed strictly before scheduling.

## 2. Regenerated 320-Scenario Dataset
- **Total Scenarios:** `320` (`train=224`, `validation=48`, `test=48`)
- **Features:** `18` pre-scheduling features (`contention_code`, `worker_profile_code`, `num_tasks`, `num_workers`, `total_cpu_capacity`, `total_mem_capacity`, `cpu_capacity_std`, `network_mbps_std`, `total_est_duration_s`, `mean_est_duration_s`, `max_est_duration_s`, `total_cpu_demand`, `mean_cpu_demand`, `total_mem_demand`, `dep_ratio`, `ready_at_start`, `workload_to_capacity_ratio`, `arrival_span_s`).
- **Winner Distribution:** `{"fcfs": 252, "min-min": 65, "heft": 3}`
- **Tie Percentage:** `84.69%`

## 3. Test Results
- `cargo fmt --all`: exited `0`.
- `cargo test -p nexus-simulator`: **10 passed, 0 failed**.

## 4. Recommendation
The dataset is **ready for multi-output score regression** (predicting the 5 continuous `score_<algo>` targets) in Phase 5.2C.
