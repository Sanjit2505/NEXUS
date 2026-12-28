# NEXUS Phase 5.2A.8 — Objective Function & Benchmark Metric Audit

## 1. Exact Metric Formulas & Source Locations

- **`crates/nexus-simulator/src/engine.rs`**:
  - `wait_s = start_s - arrival_s`
  - `makespan_s = (clock.now_s() - min_arrival).max(1)`
  - `avg_wait_s = sum(wait_s) / completed`
  - `avg_completion_s = sum(finish_s - arrival_s) / completed`
  - `throughput_tasks_per_s = completed / makespan_s`
  - `avg_cpu_utilization_pct = (sum(busy_cpu_seconds) / sum(cpu_cores * makespan_s)) * 100.0`
- **`crates/nexus-simulator/src/scenarios.rs` (`evaluate_scenario`)**:
  - Min-max normalizes `makespan_s` and `avg_wait_s` across the 5 algorithms within each scenario:
    $$J = 0.7 \times \text{norm}(\text{makespan\_s}) + 0.3 \times \text{norm}(\text{avg\_wait\_s})$$
  - When `max - min < f64::EPSILON`, normalized value is `0.0` (so identical `makespan_s` and `avg_wait_s` legitimately yield `J = 0.0` for all 5 algorithms).
  - No rounding is applied before comparison; `is_tie = (ranked[1].1 - ranked[0].1).abs() < 1e-6`.

## 2. Why FCFS Achieved Lower `avg_completion_s` (`18.33s` vs `23.33s`)
In `test_controlled_comparative_evaluation`, `w-fast` has 8 cores and `w-med` has 4 cores. `fcfs` packed both initial independent tasks (`M1`, `M2`, 2 cores each) onto `w-fast`, finishing `M2` in `5s` instead of `10s` on `w-med`. However, `M1` still took `20s` on `w-fast` and `R3_1` took `10s` after `M1`, so `makespan_s` was `30s` and `avg_wait_s` was `6.67s` for all 5 algorithms.

## 3. Evaluation of Candidate Objective Formulations
- **A. `0.7 * makespan + 0.3 * avg_wait` (Current):** Simple, but blind to execution-speed differences when `makespan` is dominated by a single critical-path task.
- **B. `0.5 * makespan + 0.3 * avg_completion + 0.2 * avg_wait` (Recommended):** Captures both cluster-wide makespan and per-task execution efficiency (`avg_completion_s`), rewarding faster worker placement without needing unmeasured energy metrics.
- **C. Adding CPU utilization / throughput:** Risky if it rewards packing onto slow machines just to inflate utilization %.

## 4. Recommendation
Adopt **Formulation B** (`0.5 * norm_makespan + 0.3 * norm_avg_completion + 0.2 * norm_avg_wait`) in `evaluate_scenario` after review, and add a 10-task bursty heterogeneous workload to expose `min-min` vs `max-min` vs `heft` differences.
