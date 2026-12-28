# NEXUS Phase 5.2C.18 — Runtime Feature Mapping Audit

## 1. 18-Feature Runtime Mapping Table

| # | Feature | Training Definition | Live Runtime Source | Reliable? |
|---:|---|---|---|---|
| 1 | `contention_code` | Discrete `{0,1,2,3}` | Derive from `workload_to_capacity_ratio` | Needs mapping |
| 2 | `worker_profile_code` | `0=Homog, 1=Heterog` | `1.0` if `cpu_capacity_std > 0` else `0.0` | **Yes** |
| 3 | `num_tasks` | Queued/ready tasks | `JobManager::list_jobs()` (status `Queued`) | **Yes** |
| 4 | `num_workers` | Online workers | `WorkerRegistry::cluster_summary().online_workers` | **Yes** |
| 5 | `total_cpu_capacity` | Sum of online `cpu_cores` | `WorkerRegistry::cluster_summary().available_cpu_cores` | **Yes** |
| 6 | `total_mem_capacity` | Sum of normalized `mem_size` (0–100) | `WorkerRegistry` has MB, not 0–100 normalized | **Scale mismatch** |
| 7 | `cpu_capacity_std` | Std dev of worker `cpu_cores` | `WorkerRegistry::list_workers()` | **Yes** |
| 8 | `network_mbps_std` | Std dev of worker `network_mbps` | **Not measured** in `WorkerRecord` | **Missing telemetry** |
| 9 | `total_est_duration_s` | Sum of `RuntimeEstimator` estimates | `RuntimeEstimator` + `JobManager` | **Yes** |
| 10 | `mean_est_duration_s` | Mean of `RuntimeEstimator` estimates | `RuntimeEstimator` + `JobManager` | **Yes** |
| 11 | `max_est_duration_s` | Max of `RuntimeEstimator` estimates | `RuntimeEstimator` + `JobManager` | **Yes** |
| 12 | `total_cpu_demand` | Sum of `cpu_cores_required` | `JobManager::list_jobs()` | **Yes** |
| 13 | `mean_cpu_demand` | Mean of `cpu_cores_required` | `JobManager::list_jobs()` | **Yes** |
| 14 | `total_mem_demand` | Sum of normalized `plan_mem` | `JobManager` has `ram_mb_required` (MB) | **Scale mismatch** |
| 15 | `dep_ratio` | Fraction of tasks with DAG parents | `Job` currently has no `parent_job_ids` (`0.0`) | **Missing in `Job`** |
| 16 | `ready_at_start` | Independent tasks ready now | `JobManager::list_jobs()` (`Queued`) | **Yes** |
| 17 | `workload_to_capacity_ratio` | `total_cpu_demand / total_cpu_capacity` | `JobManager` + `WorkerRegistry` | **Yes** |
| 18 | `arrival_span_s` | `max(created_at) - min(created_at)` | `JobManager::list_jobs()` | **Yes** |

## 2. Rust ONNX Integration Approach
- Use `ort` (`ort = "2.0.0-rc"` or `tract-onnx = "0.21"` pure Rust, zero C++ DLLs) in `crates/nexus-scheduler` to load `meta_scheduler_v4.onnx` + `scaler.json`, normalize `[1, 18]` `f32`, run inference, and pick `argmin` among `["fcfs", "round-robin", "min-min", "max-min", "heft"]`.

## 3. Verdict
**READY WITH REQUIRED TELEMETRY CHANGES**
- 14/18 features map directly from `JobManager`, `WorkerRegistry`, and `RuntimeEstimator`.
- Before live Rust inference, add `network_mbps` measurement (or `0.0` documented fallback when homogeneous LAN) and normalize `ram_mb_required / worker.total_memory_mb * 100.0` to match the `0–100` Alibaba memory scale.
