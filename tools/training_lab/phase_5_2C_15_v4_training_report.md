# NEXUS Phase 5.2C.15 — V4 GPU Training Experiment Report

## 1. Setup & Holdout Isolation
- **Dataset:** `D:\nexus\tools\training_lab\artifacts_v4\` (`train.csv = 1,824`, `validation.csv = 384`).
- **`test.csv` (`test_v4`) was NOT loaded or evaluated.**
- **Device:** `NVIDIA GeForce RTX 4050 Laptop GPU` (`cuda:0`, `17.49 MB` peak VRAM).

## 2. Validation-Split Results (`n = 384`, `221` unique / `163` tied)

| Model | MAE | MSE | Mean Regret | Oracle Acc | Unique Acc | Tied Acc |
|---|---:|---:|---:|---:|---:|---:|
| `always-fcfs` | 0.5872 | 0.6044 | 0.2167 | 62.50% | 50.23% | 79.14% |
| `always-min-min` | 0.5872 | 0.6561 | 0.3458 | 45.31% | 6.79% | 97.55% |
| `always-heft` | 0.5872 | 0.6855 | 0.4193 | 35.94% | 4.98% | 77.91% |
| `ridge_baseline` | 0.2059 | 0.0648 | 0.1046 | 75.78% | 65.61% | 89.57% |
| `NN (seed=42, 14.08s)` | 0.1385 | 0.0456 | 0.0674 | 82.55% | **74.21%** | 93.87% |
| `NN (seed=123, 14.31s)` | 0.1383 | 0.0450 | 0.0651 | 82.55% | 72.85% | 95.71% |
| **`NN (seed=2026, 14.67s)`** | **0.1368** | **0.0443** | **0.0607** | **83.33%** | 73.76% | **96.32%** |

## 3. Comparison vs V3
- Scaling from `302` to `1,824` training scenarios enabled the RTX 4050 MLP to **decisively beat Ridge Regression** on every metric: `42%` lower regret (`0.0607–0.0674` vs `0.1046`), `+7.5%` higher oracle accuracy (`82.55–83.33%` vs `75.78%`), and `+8.6%` higher unique-winner accuracy (`72.85–74.21%` vs `65.61%`).
- Checkpoints saved in `D:\nexus\tools\training_lab\results_v4\`.
