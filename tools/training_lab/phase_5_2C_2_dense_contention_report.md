# NEXUS Phase 5.2C.2 — Dense Contention Scenario Generation Report

## 1. Generated Dataset (`scenarios_v2` & `artifacts_v2`)
- **Total Scenarios:** `432` (`2, 4, 8` workers × `200, 350, 500` tasks × `4` contention levels × `2` profiles × `6` window offsets).
- **Split Sizes:** `train = 302`, `validation = 65`, `test = 65`.
- **Winner Distribution:** `{"fcfs": 417, "min-min": 8, "max-min": 7}`.
- **Tie Percentage:** `97.92%`.

## 2. Why Ties Remained High (Acceptance Criteria Not Met)
- Even with `2` workers, each Alibaba machine in `machines.parquet` has `96` CPU cores (`192` total cores for 2 workers), while `tasks.parquet` tasks request `1–4` cores each.
- Consequently, `192` cores can run ~100 tasks simultaneously without queueing, so `fcfs`, `min-min`, `max-min`, and `heft` still tie on most scenarios.

## 3. Next Step
To create genuine CPU/RAM queueing contention with real Alibaba tasks, `SimulatedMachine` capacities should be scaled to realistic edge/laptop worker sizes (e.g., `4–16` cores) or `arrival_scale = 0.0` (true simultaneous burst) should be used.
