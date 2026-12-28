# NEXUS Phase 5.2C.1 — Neural Network Evaluation Audit

## 1. Why All Models Reported Identical `oracle_match_acc = 0.8958` & `mean_regret = 0.004478`
- **No evaluation bug:** `evaluate_predictions` in `train_meta_scheduler.py` independently computes `chosen = np.argmin(y_pred, axis=1)` and `regret = y_true[i, chosen[i]] - min(y_true[i])`.
- **Test-Split Composition (`test.csv = 48` rows):**
  - **Tied scenarios:** `43 / 48` (`89.58%`), where `fcfs`, `min-min`, `max-min`, and `heft` all tie at `J = 0.0`. Any model picking among those 4 gets `0.0` regret on all 43 tied rows.
  - **Unique-winner scenarios:** `5 / 48` (`10.42%`), where `nn_rtx4050` achieved **`0.0000` (`0/5`)** unique-winner accuracy—the same as `always_heft` and `always_min_min`.
- **NN Selection Distribution (`48` test rows):** `max-min: 18`, `min-min: 11`, `fcfs: 10`, `heft: 9`.

## 2. Conclusion
`nn_rtx4050` achieved lower overall MAE (`0.056534` vs Ridge `0.073898`), but because `89.58%` of `test.csv` is tied, `oracle_match_acc` is dominated by ties. Filtering or weighting non-tied contention scenarios is recommended before the next training run.
