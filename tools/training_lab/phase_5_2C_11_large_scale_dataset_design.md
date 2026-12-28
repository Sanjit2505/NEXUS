# NEXUS Phase 5.2C.11 — Large-Scale Dataset Expansion Design (`scenarios_v4` & `artifacts_v4`)

## 1. Scenario Generation Diversity (2,592 Scenarios)
- **Grid:**
  - Workers: `[2, 4, 8, 12]` (4 tiers)
  - Tasks: `[150, 300, 500]` (3 tiers)
  - Burst scales: `[0.01, 0.002, 0.0005, 0.0]` (4 tiers)
  - Worker profiles: `[Homogeneous, Heterogeneous]` (2 tiers)
  - Disjoint task-window repetitions: `27` windows × `4 × 3 × 4 × 2` = **`2,592` scenarios**
- **Window Separation (`tasks.parquet` has `14,241,151` valid rows):**
  - `train` (`1,824` scenarios): `tasks.parquet` rows `[200,000 .. 2,000,000)`
  - `validation` (`384` scenarios): `tasks.parquet` rows `[2,500,000 .. 3,000,000)`
  - `test_v4` (untouched final holdout, `384` scenarios): `tasks.parquet` rows `[3,500,000 .. 4,000,000)`
  - **Zero overlap** with `v3` (`[0 .. 50,500)`) or `holdout_v3` (`[100,000 .. 150,500)`).

## 2. Generation Time & Storage Estimates
- Measured `nexus-sim --release` throughput: `72` scenarios in `17s` (`~4.2` scenarios/s).
- **Estimated generation time for `2,592` scenarios:** `~10 minutes` (or `~3–4 minutes` with Rayon scenario-level parallelism).
- **Estimated storage:** `master_scenario_manifest.json` `~15–20 MB`; `train.csv` / `validation.csv` / `test.csv` `< 2 MB` total.

## 3. Experimental Validity & Model Comparison
- Preserve all 18 pre-scheduling features, all 5 algorithms, and Formulation B ($J = 0.5 \cdot \text{norm\_ms} + 0.3 \cdot \text{norm\_comp} + 0.2 \cdot \text{norm\_wait}$).
- Compare **Ridge baseline**, **Huber NN**, and **Hybrid NN** (early stopping on `validation` Huber loss, not noisy `val_regret`) across seeds `[42, 123, 2026]`.
- Evaluate on `test_v4` **once** at the end; never tune hyperparameters on `test_v4`.

## 4. Affected Files (Pending Approval)
- `crates/nexus-simulator/src/main.rs`: Add `--nexus-v4` / `--offset-step` support.
- `tools/training_lab/dataset_builder.py`: Build `artifacts_v4/`.
- `tools/training_lab/train_decision_aware.py`: Train & evaluate on `artifacts_v4/`.
