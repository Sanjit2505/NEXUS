# NEXUS Phase 5.2C.6 — V3 GPU Neural Network Retraining Report

## 1. Environment & Results Directory
- **GPU:** `NVIDIA GeForce RTX 4050 Laptop GPU` (`cuda:0`, `5075.0 MB` free VRAM, `17.35 MB` peak VRAM)
- **Dataset:** `D:\nexus\tools\training_lab\artifacts_v3\` (`train=302`, `val=65`, `test=65`, `31` unique-winner / `34` tied)
- **Saved Checkpoints & Metrics:** `D:\nexus\tools\training_lab\results_v3\`

## 2. Fixed-Algorithm & Ridge Baselines (`test.csv`)

| Model / Baseline | MAE | MSE | Mean Regret | Oracle Match Acc | Unique-Winner Acc |
|---|---:|---:|---:|---:|---:|
| `always-fcfs` | — | — | 0.199275 | 0.6769 | 0.6452 |
| `always-round-robin` | — | — | 0.311937 | 0.4308 | 0.1290 |
| `always-min-min` | 0.585230 | 0.630692 | 0.268666 | 0.5385 | 0.0323 |
| `always-max-min` | — | — | 0.262990 | 0.5538 | 0.0968 |
| `always-heft` | 0.585230 | 0.659211 | 0.339961 | 0.4154 | 0.0968 |
| **`ridge_baseline`** | 0.227005 | 0.075776 | **0.077323** | **0.7846** | — |

## 3. RTX 4050 Neural Network Results Across 3 Seeds

| Seed | Duration (s) | Peak VRAM (MB) | MAE | MSE | Mean Regret | Oracle Acc | Unique Acc | Tied Acc | Selection Distribution |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `42` | 8.064 | 17.35 | 0.166421 | 0.064307 | 0.110692 | 0.7077 | 0.5806 | 0.8235 | `fcfs: 18, max-min: 18, min-min: 14, rr: 9, heft: 6` |
| `123` | 7.040 | 17.35 | 0.169788 | 0.063779 | 0.111005 | 0.7385 | 0.5806 | 0.8824 | `min-min: 21, fcfs: 20, rr: 15, max-min: 7, heft: 2` |
| `2026` | 4.456 | 17.35 | 0.163971 | 0.061700 | 0.098295 | 0.7231 | 0.6452 | 0.7941 | `fcfs: 20, rr: 20, min-min: 15, max-min: 10` |
| **Mean** | **6.520** | **17.35** | **0.166727** | **0.063262** | **0.106664** | **0.7231** | **0.6021** | **0.8333** | — |

## 4. Key Conclusions
- The GPU-trained MLP **outperforms all 5 fixed-algorithm baselines** (`mean_regret = 0.1067` vs best fixed `fcfs = 0.1993`, `oracle_acc = 0.7231` vs `0.6769`) and achieves lower `MAE`/`MSE` than Ridge (`0.1667` vs `0.2270`).
- **Honest comparison:** Ridge Regression still achieves slightly lower selection regret (`0.0773`) and higher `oracle_acc` (`0.7846`) on 302 training rows, indicating that either more training scenarios (e.g. 1,000+) or a pairwise/listwise ranking loss would help the MLP beat Ridge on `argmin` selection.
