# NEXUS Phase 5.2C.13 — V4 Dataset Integrity Audit

## 1. Integrity Verification (`scenarios_v4/master_scenario_manifest.json`)
- **Total Scenarios:** `2,592` (`2,592` unique `scenario_id`s, `0` duplicates).
- **NaN / Inf Count:** `0` across all `scores` and `pre_scheduling_features`.
- **All 5 Algorithms:** Validated across all `2,592` scenarios.

## 2. Split Counts & Disjoint Task-Window Ranges

| Split | Count | `task_offset` Range | Tied | Tied % | Unique Winners | Unique-Winner Distribution |
|---|---:|---|---:|---:|---:|---|
| `train` | 1,824 | `[200,000 .. 1,867,500]` | 765 | 41.94% | 1,059 | `fcfs: 531, rr: 231, max-min: 154, min-min: 95, heft: 48` |
| `validation` | 384 | `[2,500,000 .. 2,847,500]` | 163 | 42.45% | 221 | `fcfs: 111, rr: 48, max-min: 36, min-min: 15, heft: 11` |
| `test_v4` (untouched) | 384 | `[3,500,000 .. 3,847,500]` | 170 | 44.27% | 214 | `fcfs: 116, rr: 49, max-min: 27, min-min: 15, heft: 7` |

## 3. Verdict
All 10 integrity checks **PASSED**. `scenarios_v4` is clean, disjoint, and ready for `artifacts_v4` CSV/scaler generation and GPU training.
