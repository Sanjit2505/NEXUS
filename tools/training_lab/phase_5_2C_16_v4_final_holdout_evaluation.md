# NEXUS Phase 5.2C.16 — V4 Final Holdout Evaluation (`test_v4`)

## 1. Evaluation Protocol
- **Dataset:** `D:\nexus\tools\training_lab\artifacts_v4\test.csv` (`384` untouched scenarios: `214` unique-winner, `170` tied; `tasks.parquet` `[3,500,000 .. 3,847,500)`).
- **Checkpoints:** `results_v4/nn_v4_seed_42.pt`, `nn_v4_seed_123.pt`, `nn_v4_seed_2026.pt` (evaluated once, no tuning).

## 2. Final Holdout Results (`n = 384`)

| Model | MAE | MSE | Mean Regret | Oracle Acc | Unique Acc | Tied Acc |
|---|---:|---:|---:|---:|---:|---:|
| `always-fcfs` | 0.5874 | 0.6084 | 0.2168 | 64.32% | 54.21% | 77.06% |
| `always-round-robin` | 0.5874 | 0.6267 | 0.2626 | 46.88% | 22.90% | 77.06% |
| `always-max-min` | 0.5874 | 0.6474 | 0.3145 | 50.78% | 12.62% | 98.82% |
| `always-min-min` | 0.5874 | 0.6597 | 0.3450 | 46.09% | 7.01% | 95.29% |
| `always-heft` | 0.5874 | 0.6954 | 0.4343 | 35.16% | 3.27% | 75.29% |
| `ridge_baseline` | 0.2105 | 0.0684 | 0.0977 | 76.30% | 64.95% | 90.59% |
| `NN (seed=42)` | 0.1327 | 0.0421 | 0.0518 | 84.11% | 77.10% | 92.94% |
| `NN (seed=123)` | 0.1333 | 0.0421 | 0.0485 | 85.16% | **78.04%** | 94.12% |
| **`NN (seed=2026)`** | **0.1320** | **0.0416** | **0.0447** | **85.68%** | **78.04%** | **95.29%** |

## 3. Conclusion
The `v4` GPU-trained `MetaSchedulerMLP` generalizes cleanly from validation (`0.0607–0.0674` regret) to the untouched `test_v4` holdout (`0.0447–0.0518` regret), cutting regret by **54% vs Ridge** (`0.0977`) and **79% vs the best fixed scheduler** (`fcfs = 0.2168`).
