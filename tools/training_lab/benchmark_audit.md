# NEXUS Phase 5.2A — Benchmark & Dataset-Label Audit

## 1. Winner Selection & Tie Detection
In `crates/nexus-simulator/src/scenarios.rs` (`evaluate_scenario`):
- Objective: $J = 0.7 \times \text{normalized\_makespan} + 0.3 \times \text{normalized\_avg\_wait}$ (lower is better).
- `ranked` sorts `[fcfs, round-robin, min-min, max-min, heft]` by $J$ ascending.
- `is_tie = (ranked[1].1 - ranked[0].1).abs() < 1e-6`.
- `winning_algorithm = ranked[0].0` — so when multiple algorithms tie at `0.0`, `winning_algorithm` picks whichever tied algorithm appears first in `[fcfs, round-robin, min-min, max-min, heft]` (causing `fcfs` to be picked over `min-min` on 227 ties, and `min-min` over `max-min`/`heft` on 65 ties).

## 2. Exact 320-Scenario Statistics
- **Total scenarios:** `320`
- **Unique-winner scenarios:** `27` (`fcfs`: 27)
- **Tied scenarios:** `293` (`91.56%`)
- **All-scenario `winning_algorithm` counts:** `fcfs: 254`, `min-min: 65`, `round-robin: 1`
- **Winner margin:** `min = 0.0`, `median = 0.0`, `max = 0.7828`

| Algorithm | Mean $J$ | Median $J$ | Min $J$ | Max $J$ | Best or Tied for Best |
|---|---:|---:|---:|---:|---:|
| `fcfs` | 0.1158 | 0.0000 | 0.0000 | 1.0000 | 254 / 320 |
| `round-robin` | 0.1811 | 0.0000 | 0.0000 | 1.0000 | 194 / 320 |
| `min-min` | 0.0177 | 0.0000 | 0.0000 | 0.7828 | 291 / 320 |
| `max-min` | 0.0177 | 0.0000 | 0.0000 | 0.7828 | 291 / 320 |
| `heft` | 0.0177 | 0.0000 | 0.0000 | 0.7828 | 291 / 320 |

## 3. Execution & Transfer Formula (`engine.rs`)
- **Transfer time:** `transfer_s = ((m_lat / 1000.0) + (input_bytes / (m_mbps * 125_000.0))).round() as i64`
- **Execution time:** `exec_s = ((t.duration_s as f64) * (4.0 / m_cores)).round().max(1.0) as i64`
- **Total run time:** `total_run_s = (transfer_s + exec_s).max(1)`
- **No double-counting / no future leakage:** `wait_s = start_s - arrival_s` is tracked separately; `RuntimeEstimator` only uses pre-scheduling `WorkerSnapshot`s.

## 4. Recommendation on Dataset Readiness
- **Not yet ready for single-label classification** because `91.56%` of scenarios are ties, and `min-min`/`max-min`/`heft` tie with each other on `291/320` scenarios.
- **Ready for:** Regression/ranking over the 5 continuous `score_<algo>` columns, or training after filtering to non-tied scenarios / adding denser contention windows.
