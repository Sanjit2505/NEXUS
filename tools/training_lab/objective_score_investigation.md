# NEXUS Phase 5.2A.3 — Objective Score & Scenario Diversity Investigation

## 1. Root Causes of the 91.56% Tie Rate

1. **Single-task `select_worker` equivalence (`crates/nexus-scheduler/src/algorithms.rs`):**
   - `MinMinScheduler::select_worker`, `MaxMinScheduler::select_worker`, and `HeftScheduler::select_worker` all select `min_by(|a, b| estimator.estimate_total_ms(job, a))`.
   - Because `engine.rs` dispatches one ready task at a time, `min-min`, `max-min`, and `heft` produce **identical** worker selections and **identical** $J$ scores in all 320 scenarios (`zero=291, nonzero=29`).
2. **Low-contention sparse windows (`crates/nexus-simulator/src/scenarios.rs`):**
   - Even with `Extreme` (`0.001x`) arrival scaling, `191 / 320` scenarios (`59.69%`) have all 5 algorithms tying at $J = 0.0$ because 20 machines easily absorb 20–100 tasks without queueing.

## 2. Exact 320-Scenario Tie-Group & Score Breakdown
- **5-way tie (all 5 tied for best):** `191` (`59.69%`)
- **4-way tie:** `35` (`10.94%`)
- **3-way tie (`min-min = max-min = heft`):** `65` (`20.31%`)
- **2-way tie:** `2` (`0.63%`)
- **Unique winner (1 algorithm):** `27` (`8.44%`, all `fcfs`)

| Algorithm | Zero ($J = 0.0$) | Nonzero ($J > 0.0$) |
|---|---:|---:|
| `fcfs` | 254 | 66 |
| `round-robin` | 194 | 126 |
| `min-min` | 291 | 29 |
| `max-min` | 291 | 29 |
| `heft` | 291 | 29 |

## 3. Recommended ML Formulation
- **Do not use single-label classification** on `winning_algorithm` while 91.56% of scenarios are ties.
- **Recommended:** **Multi-output score regression** (predicting `[score_fcfs, score_round_robin, score_min_min, score_max_min, score_heft]`) or **pairwise ranking** after implementing true batch-level `MaxMin` (largest-task-first) and DAG-rank `HEFT` in `nexus-scheduler`.

## 4. Prioritized Corrective-Action Plan
1. **Implement batch-level `MaxMin` & DAG-rank `HEFT`** in `nexus-scheduler` / `engine.rs` so `min-min`, `max-min`, and `heft` differ when multiple tasks are ready simultaneously.
2. **Add high-density burst scenarios** (e.g., `tasks_limit = 500`, `machines_limit = 4..8`, `arrival_scale = 0.0`) to create genuine queueing contention.
3. **Add pre-scheduling workload features** (`avg_cpu_req`, `cpu_req_var`, `mem_req_var`, `dep_ratio`, `cluster_total_cores`) to `dataset_builder.py`.
