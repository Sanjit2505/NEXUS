# NEXUS Phase 5.2C.9 — Decision-Aware Training Experiment Report

## 1. Untouched Holdout Verification
- **`scenarios_holdout_v3`:** `72` scenarios (`2,4,8` workers × `200,350,500` tasks × `4` burst scales × `2` profiles), `offset >= 100,000`, `seed = 999`.
- **Zero Overlap:** `artifacts_v3` uses `tasks.parquet` rows `[0 .. 50,500)`, while `scenarios_holdout_v3` uses `[100,000 .. 150,500)`.

## 2. Untouched Holdout Evaluation (`n = 72`)

| Model | MAE | MSE | Mean Regret | Oracle Acc | Unique Acc | Tied Acc |
|---|---:|---:|---:|---:|---:|---:|
| `always-fcfs` | 0.5991 | 0.6174 | 0.2239 | 59.72% | 43.48% | 88.46% |
| `always-round-robin` | 0.5991 | 0.6324 | 0.2613 | 45.83% | 21.74% | 88.46% |
| `always-max-min` | 0.5991 | 0.6478 | 0.2999 | 44.44% | 15.22% | 96.15% |
| `always-min-min` | 0.5991 | 0.6575 | 0.3242 | 45.83% | 17.39% | 96.15% |
| `always-heft` | 0.5991 | 0.6842 | 0.3909 | 33.33% | 2.17% | 88.46% |
| **`ridge_baseline`** | 0.2152 | 0.0718 | **0.0848** | **73.61%** | **63.04%** | 92.31% |
| `Huber NN` (3-seed mean) | **0.1630** | **0.0575** | 0.1117 | 69.91% | 55.07% | 96.15% |
| `Hybrid NN` (3-seed mean) | 0.2401 | 0.1013 | 0.1147 | 68.98% | 52.17% | **98.72%** |

### Per-Seed Breakdown (RTX 4050 `cuda:0`, `17.35–17.36 MB` Peak VRAM)
- **Huber NN:**
  - `seed=42`: `regret=0.1067`, `oracle=70.83%`, `uniq=56.52%`
  - `seed=123`: `regret=0.1325`, `oracle=66.67%`, `uniq=50.00%`
  - `seed=2026`: `regret=0.0958`, `oracle=72.22%`, `uniq=58.70%`
- **Hybrid NN (`val_regret` early stopping):**
  - `seed=42` (`4.23s`, `val_regret=0.0243`): `regret=0.1077`, `oracle=70.83%`, `uniq=54.35%`, `tied=100.0%`
  - `seed=123` (`3.97s`, `val_regret=0.0192`): `regret=0.1164`, `oracle=66.67%`, `uniq=50.00%`, `tied=96.15%`
  - `seed=2026` (`5.71s`, `val_regret=0.0263`): `regret=0.1199`, `oracle=69.44%`, `uniq=52.17%`, `tied=100.0%`

## 3. Conclusions
- Both NNs cut regret by **~50%** vs the best fixed algorithm (`fcfs = 0.2239`).
- Selecting the best epoch by `val_regret` on `65` validation rows overfit slightly to `val` (`val_regret = 0.019–0.026` vs `holdout = 0.108–0.120`), so `Huber NN` (`0.1117` mean regret) slightly outperformed `Hybrid NN` (`0.1147` mean regret), while `Ridge` (`0.0848`) remains the strongest selector at `n_train = 302`.
