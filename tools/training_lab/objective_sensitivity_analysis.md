# NEXUS Phase 5.2A.9 — Objective Function Sensitivity Analysis

## 1. Metric Definitions & Relationship
In `crates/nexus-simulator/src/engine.rs`:
- `wait_s = start_s - arrival_s`
- `completion_s = finish_s - arrival_s = wait_s + total_run_s`
- Thus, `avg_completion_s` **already includes** `avg_wait_s` plus actual machine-dependent execution and transfer time.

## 2. Sensitivity Analysis Across 320 Scenarios (`master_scenario_manifest.json`)

| Formulation | Weights ($w_m, w_c, w_w$) | Ties / 320 | Tie % | Winner Distribution |
|---|---|---:|---:|---|
| **A** (Current) | `0.70, 0.00, 0.30` | 293 | 91.56% | `fcfs: 254, min-min: 65, round-robin: 1` |
| **B** (Proposed) | `0.50, 0.30, 0.20` | 269 | 84.06% | `fcfs: 252, min-min: 68` |
| **C** | `0.60, 0.25, 0.15` | 269 | 84.06% | `fcfs: 252, min-min: 68` |
| **D** | `0.40, 0.40, 0.20` | 269 | 84.06% | `fcfs: 252, min-min: 68` |

## 3. Suitability of Per-Scenario Min-Max Normalization for ML
- Per-scenario min-max normalization scales $J \in [0, 1]$ per scenario, which is ideal for **pairwise ranking** or **relative score regression** during training.
- At inference time, the neural network outputs predicted relative scores $\hat{J}_a$ for the 5 algorithms and selects $\arg\min_a \hat{J}_a$, so no test-time min-max normalization across algorithms is needed.

## 4. Recommendation
Adopt **Formulation B** ($J = 0.5 \cdot \text{norm\_makespan} + 0.3 \cdot \text{norm\_avg\_completion} + 0.2 \cdot \text{norm\_avg\_wait}$) — it reduces ties from `91.56%` to `84.06%`, rewards faster worker placement, and is stable across weight perturbations (B, C, D all yield identical winners).
