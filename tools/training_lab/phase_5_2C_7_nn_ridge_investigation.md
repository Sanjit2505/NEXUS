# NEXUS Phase 5.2C.7 — NN vs Ridge Performance Investigation

## 1. Consistency Verification
- Verified that `ridge_baseline` and `nn_rtx4050` use the exact same `x_test`, `y_test` (`65` scenarios: `31` unique-winner, `34` tied), and `evaluate_predictions`.
- `ridge_baseline` is deterministic (`regret = 0.077323`, `oracle_acc = 0.7846`) across all 3 seeds.

## 2. Unique-Winner vs Tied-Scenario Breakdown

| Model | Unique Regret | Tied Regret | Unique Acc | Tied Acc | Disagree w/ Ridge |
|---|---:|---:|---:|---:|---:|
| **`ridge_baseline`** | **0.0863** | **0.0691** | **0.7419** | 0.8235 | 0 / 65 |
| `NN (seed=42)` | 0.1482 | 0.0765 | 0.5806 | 0.8235 | 30 / 65 |
| `NN (seed=123)` | 0.1531 | 0.0726 | 0.5806 | **0.8824** | 25 / 65 |
| `NN (seed=2026)` | 0.1141 | 0.0838 | 0.6452 | 0.7941 | 23 / 65 |

## 3. Per-Algorithm MAE Comparison (`[fcfs, round-robin, min-min, max-min, heft]`)
- **Ridge:** `[0.2093, 0.2262, 0.2484, 0.2437, 0.2075]`
- **NN (seed=42):** `[0.1429, 0.2091, 0.1612, 0.1565, 0.1624]`
- **NN (seed=123):** `[0.1516, 0.2109, 0.1670, 0.1606, 0.1589]`
- **NN (seed=2026):** `[0.1373, 0.2059, 0.1598, 0.1569, 0.1600]`

## 4. Why Lower MAE/MSE Does Not Guarantee Lower Regret
1. **Loss mismatch:** `HuberLoss` optimizes **pointwise score accuracy** per output neuron, not **pairwise/listwise ranking (`argmin`)**. Small `0.05` calibration shifts between two close scores (`fcfs` vs `min-min`) can flip `argmin` and cause regret even when overall MAE is lower.
2. **Sample size (`n_train = 302`):** With `302` training rows and `18` features, linear Ridge has lower variance on `argmin` boundaries than an uncalibrated MLP.
3. **Recommendation:** Next experiment (when approved) should test **pairwise/ranking loss** (or `MSE + pairwise margin loss`) and/or **larger scenario count** (`1,000+` scenarios) so the NN directly optimizes `argmin` regret.

## 5. Overfitting Check (`artifacts_v3/training_history.json`, seed 2026)
- **Epoch 1:** `train_loss = 0.033080`, `val_loss = 0.029326`
- **Epoch 100:** `train_loss = 0.011281`, `val_loss = 0.011457` (`min val_loss = 0.011431`)
- **Conclusion:** Minimal train-val gap (`0.00018`), so the MLP is **not severely overfitting**; the regret gap vs Ridge is due to pointwise `HuberLoss` vs `argmin` ranking alignment.
