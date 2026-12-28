# NEXUS Phase 5.2C.21A — ONNX Integration Readiness Check

1. **Raw vs Scaled:** `build_runtime_features()` in `crates/nexus-scheduler/src/features.rs` returns **raw** `[f32; 18]` features.
2. **Scaler Requirement:** `deployment_v4/scaler.json` (`mean`, `std`) **must** be applied (`(x - mean) / std`) in Rust before passing `[1, 18]` to `meta_scheduler_v4.onnx`.
3. **18-Feature Ordering:** Exact match to `deployment_v4/scaler.json`; no feature is scaled twice or omitted.
4. **Memory & Dependency Semantics:** `total_mem_capacity = num_workers * 100.0`, `job_mem = (ram_mb / mean_worker_ram_mb) * 100.0`, `dep_ratio` matches `scenarios_v4`.
5. **Network Telemetry:** `WorkerRecord` stores `measured_network_mbps: Option<f64>` and `network_measured_at: Option<Instant>`.

## Verdict: **READY** for `ort` ONNX Runtime integration in Phase 5.2C.21B.
