# NEXUS Phase 5.2C.14 — V4 ML Artifact Build Report

## 1. Build Summary (`tools/training_lab/artifacts_v4/`)
- **Source:** `datasets/external/alibaba_2018/simulation/scenarios_v4/master_scenario_manifest.json`
- **Total Scenarios:** `2,592` (`train.csv = 1,824`, `validation.csv = 384`, `test.csv = 384`)
- **Features:** `18` pre-scheduling features; `scaler.json` fitted **only** on `train.csv` (`1,824` rows).
- **Tie Percentage:** `42.36%`
- **All-Scenario `winning_algorithm` Distribution:** `{"fcfs": 1618, "min-min": 359, "round-robin": 332, "max-min": 217, "heft": 66}`

## 2. Generated Files
- `train.csv`, `validation.csv`, `test.csv`, `scaler.json`, `label_map.json`, `dataset_manifest.json`
