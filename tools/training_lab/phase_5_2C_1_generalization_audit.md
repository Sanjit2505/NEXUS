# NEXUS Phase 5.2C.1 — Dataset Generalization Audit

## 1. Scenario Independence & Splitting
- **Task Window Overlap:** `0` shared `task_offset`s between `train` (rows 0–223), `validation` (224–271), and `test` (272–319).
- **Split Sizes:** `train.csv = 224`, `validation.csv = 48`, `test.csv = 48`.
- **Machine Reuse:** Machines are sampled from `machines.parquet` (`m_lim = 10..20`), with `Heterogeneous` profile scaling `cpu_cores`, `network_mbps`, and `latency_ms` by `seed`.

## 2. Feature Analysis (18 Pre-Scheduling Features)
- **Missing values:** `0` across all 320 rows.
- **Constant features:** `0` (`[]`).
- **Feature leakage:** None; all 18 features are computed strictly from `machines` and `tasks` prior to simulation.

## 3. Target Analysis (`score_<algo>`)
| Target | Mean | Std Dev | Max |
|---|---:|---:|---:|
| `score_fcfs` | 0.1400 | 0.2958 | 1.0000 |
| `score_round_robin` | 0.2422 | 0.3175 | 1.0000 |
| `score_min_min` | 0.0263 | 0.0937 | 0.7125 |
| `score_max_min` | 0.0263 | 0.0937 | 0.7125 |
| `score_heft` | 0.0251 | 0.0908 | 0.7125 |

## 4. Final Decision
- **Ready for multi-output regression training?** **YES** — zero train/val/test window overlap, zero missing/constant features, and non-zero target variance across all 5 algorithms.
- **Recommended Baselines:** Always-pick-HEFT, Always-pick-Min-Min, Linear/Ridge multi-output regression, and `StrategySelectionNet` (MLP).
