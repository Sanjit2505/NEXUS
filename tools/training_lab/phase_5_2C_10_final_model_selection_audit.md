# NEXUS Phase 5.2C.10 — Final Meta-Scheduler Model Selection Audit

## 1. Audit Verification (Read-Only)
- **Identical Holdout & Targets:** Verified `train_decision_aware.py` evaluates `fixed_holdout`, `ridge_holdout`, `huber_nn_holdout`, and `hybrid_nn_holdout` on the exact same `72` rows (`scenarios_holdout_v3`) using `detailed_metrics`.
- **Holdout Independence:** `scenarios_holdout_v3` uses `tasks.parquet` rows `[100,000 .. 150,500)` (`seed=999`), completely disjoint from `artifacts_v3` (`[0 .. 50,500)`). The 72-scenario holdout is now **consumed**.
- **Mathematical Verification of `hybrid_ranking_loss`:**
  - `gap_ji[b, i, j] = y_true[b, j] - y_true[b, i]`. `valid_mask = gap_ji > 1e-6` selects pairs where algorithm $i$ strictly beats $j$.
  - `pred_diff[b, i, j] = y_pred[b, i] - y_pred[b, j]`. `F.relu(pred_diff + margin) * gap_ji` correctly penalizes violations of $\hat{y}_i + m \le \hat{y}_j$ with zero gradient on tied pairs.

## 2. Why Hybrid NN Underperformed Ridge (`0.1147` vs `0.0848` Regret)
1. **Validation-Regret Overfitting (`n_val = 65`):** Selecting the checkpoint minimizing discrete `val_regret` on `65` validation rows (`val_regret = 0.0192–0.0263`) overfitted to `validation.csv` and degraded holdout generalization (`0.1077–0.1199`).
2. **Sample-Size vs Parameter Count (`n_train = 302`):** Linear Ridge (`95` parameters) has lower variance than the `3,429`-parameter MLP (`18 → 64 → 32 → 5`) at `302` training scenarios.

## 3. Model Selection Conclusion & Recommendation
- **Production Meta-Scheduler Decision:** **Select `Ridge Regression` (`regret = 0.0848`, `oracle_acc = 73.61%`, `unique_acc = 63.04%`)** as the current Level 1 Meta-Scheduler baseline—it is deterministic, fast, and outperforms all 5 fixed algorithms (`fcfs = 0.2239`) and both 302-row NNs on the untouched holdout.
- **Justified Next Experiment:** Scale `scenarios_v3` from `432` to **`2,000+` scenarios** so the MLP has sufficient sample-to-parameter ratio to outperform linear Ridge.
