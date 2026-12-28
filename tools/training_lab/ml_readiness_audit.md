# NEXUS Phase 5.2A.9 — ML Target & Objective Implementation Readiness Audit

## 1. Verified Definitions & Tie Mechanics
- **Makespan:** `clock.now_s() - min_arrival` (`engine.rs`).
- **Average Waiting Time:** `mean(start_s - arrival_s)` (`engine.rs`).
- **Average Completion Time:** `mean(finish_s - arrival_s) = mean(wait_s + total_run_s)` (`engine.rs`). **Verified:** `avg_completion_s` includes `avg_wait_s`.
- **Tie Counting & Tie-Breaking:** `is_tie = (ranked[1].1 - ranked[0].1).abs() < 1e-6`. When tied, `winning_algorithm = ranked[0].0` deterministically picks the first tied algorithm in `[fcfs, round-robin, min-min, max-min, heft]`.
- **Why 84.06% (269/320) Remain Tied:**
  1. Many 20–100 task windows on 4–20 machines have low contention, so all 5 algorithms achieve identical `makespan_s`, `avg_wait_s`, and `avg_completion_s`.
  2. `min-min`, `max-min`, and `heft` still tie with each other when tasks are independent and homogeneous.

## 2. Per-Scenario Min-Max Normalization & Inference Comparability
- When all 5 algorithms have identical values (`max - min < f64::EPSILON`), `norm(...)` returns `0.0` for all 5.
- **Cross-scenario comparability:** Per-scenario min-max normalization makes scores **relative within each scenario** (`0.0` = best in that scenario, `1.0` = worst in that scenario), which is valid for **ranking / multi-output relative score regression** (`argmin_a pred[a]`), but **not** for predicting absolute latency in seconds.
- **Inference:** At inference time, the model predicts the 5 relative scores directly from pre-scheduling features and picks `argmin_a`, requiring no test-time outcome normalization.

## 3. ML Target Design Comparison
1. **Predict normalized $J$ scores for all 5 algorithms (Recommended):** Directly aligns with `argmin_a J_a` at inference and handles ties naturally (`[0, 0, 0, 0, 0]`).
2. **Predict raw metrics + compute $J$:** Harder to calibrate across wildly varying trace durations (`1s` to `598,244s`).
3. **Single-label classification on `winning_algorithm`:** Unsuitable while `84.06%` of scenarios are ties (`fcfs: 252, min-min: 68`).

## 4. Final Decisions
- **Is Formulation B ready to implement?** **YES** — `J = 0.5 * norm_makespan + 0.3 * norm_avg_completion + 0.2 * norm_avg_wait` is safe, well-defined, and reduces ties from `91.56%` to `84.06%`.
- **Is the current 320-scenario dataset ready for ML training?** **NO** — `84.06%` ties and only `2` active winner classes (`fcfs`, `min-min`) in single-label form; needs higher-contention burst scenarios and richer pre-scheduling features first.
- **Single next implementation phase:** **Implement Formulation B in `scenarios.rs` + expand `dataset_builder.py` with pre-scheduling workload/cluster features and denser contention scenarios.**
