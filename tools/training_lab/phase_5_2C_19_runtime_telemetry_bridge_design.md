# NEXUS Phase 5.2C.19 — Runtime Telemetry Bridge Design

## 1. Network Telemetry (`network_mbps_std`)
- **Measurement Source:** Measure actual throughput `(bytes_transferred * 8) / (duration_s * 1_000_000)` during Phase 2.3/2.5 TCP file/result transfers (`transfer_server.rs` / `result_server.rs`) on the master, rather than synthetic pings.
- **Fallback:** If a worker has not yet completed a transfer, mark `measured_network_mbps: Option<f64> = None` (excluded from `network_mbps_std`, or `0.0` if `< 2` measured workers).
- **Protobuf (`nexus.proto`):** Add `double network_mbps = 9;` to `Heartbeat` (optional/0.0 when unmeasured).

## 2. Memory Feature Compatibility (`total_mem_capacity` & `total_mem_demand`)
- **Training-Time Semantics:** In `scenarios_v4`, each worker had `mem_normalized = 100` (representing `100%` of that worker's RAM), and `plan_mem` was `0–100` (`%` of a worker's RAM).
- **Live Runtime Transformation (No Invented Constants):**
  - `worker_mem_capacity = 100.0` (100% of worker's `total_memory_mb`).
  - `job_mem_demand = (job.ram_mb_required as f64 / mean_worker_total_ram_mb) * 100.0`.

## 3. Dependency Ratio (`dep_ratio`)
- **Simulator Definition (`scenarios.rs`):** `dep_ratio = count(!task.is_independent) / num_tasks`.
- **Live `Job` Extension (`crates/nexus-master/src/job.rs`):** Add `pub parent_job_ids: Vec<String>` (default `vec![]` for independent jobs). `dep_ratio = jobs.iter().filter(|j| !j.parent_job_ids.is_empty()).count() as f64 / jobs.len() as f64`.

## 4. Architecture & Implementation Steps
1. Extend `Heartbeat` in `proto/nexus.proto` with `network_mbps` and `WorkerRecord` in `registry.rs` with `measured_network_mbps: Option<f64>`.
2. Record TCP transfer throughput in `transfer_server.rs` into `WorkerRegistry`.
3. Add `parent_job_ids: Vec<String>` to `Job` and `JobSubmission` in `job.rs`.
4. Add `build_runtime_features(workers, jobs, estimator) -> [f32; 18]` in `crates/nexus-scheduler`.

## 5. Risks & Unresolved Decisions
- **Risk:** `v4` was trained on Alibaba `plan_mem` distributions; live `ram_mb_required / mean_worker_ram_mb * 100` assumes homogeneous RAM scale across workers.
- **Unresolved Decision:** Whether `tract-onnx` (pure Rust, zero external DLLs) or `ort` (C++ ONNX Runtime) should be used for Phase 5.2C.20 Rust inference.
