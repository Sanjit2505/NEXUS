# NEXUS Phase 5.2A.7 — Controlled Comparative Scheduler Evaluation

## 1. Methodology
All five algorithms (`fcfs`, `round-robin`, `min-min`, `max-min`, `heft`) were evaluated on identical initial cluster states and task sets using `nexus_simulator::scenarios::evaluate_scenario` with `J = 0.7 * norm_makespan + 0.3 * norm_avg_wait`.

## 2. Controlled Heterogeneous + DAG Evaluation Results (`test_controlled_comparative_evaluation`)
Cluster: 3 heterogeneous workers (`w-fast`, `w-med`, `w-slow`).
Tasks: `j1:M1` (40s, indep), `j1:M2` (10s, indep), `j1:R3_1` (20s, depends on `M1`).

| Algorithm | Completed | Makespan (s) | Alloc Failures | Avg Wait (s) | Avg Completion (s) | Avg CPU Util (%) |
|---|---:|---:|---:|---:|---:|---:|
| `fcfs` | 3 | 30 | 0 | 6.67 | 18.33 | 19.44 |
| `round-robin` | 3 | 30 | 0 | 6.67 | 23.33 | 27.78 |
| `min-min` | 3 | 30 | 0 | 6.67 | 23.33 | 27.78 |
| `max-min` | 3 | 30 | 0 | 6.67 | 23.33 | 27.78 |
| `heft` | 3 | 30 | 0 | 6.67 | 23.33 | 27.78 |

## 3. Analysis & Limitations
- `fcfs` achieved a lower `avg_completion_s` (`18.33s` vs `23.33s`) because it packed both initial tasks onto `w-fast` (`8` cores).
- However, because `evaluate_scenario` currently scores `J` using only `makespan_s` and `avg_wait_s` (and not `avg_completion_s`), all 5 tied on `J = 0.0`.
- Energy consumption is intentionally omitted because reliable power telemetry is unavailable.
