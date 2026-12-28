# NEXUS Phase 6.0 — Complete Codebase Audit

## 1. Architecture & Dependency Map

```text
nexus-master.exe
  ├── nexus-proto (gRPC NexusControl: RegisterWorker, SendHeartbeat, SubscribeAssignments, RespondJobOffer, AcknowledgeJobAssignment, ReportJobStatus)
  ├── nexus-scheduler (Fcfs, RoundRobin, MinMin, MaxMin, Heft, build_runtime_features, OnnxMetaScheduler via ort)
  ├── nexus-transfer (TCP chunked file transfer :50052 & result upload :50053, SHA-256, .part resume)
  └── JobManager + WorkerRegistry + AssignmentManager + WorkloadRegistry

worker.exe (standalone)
  ├── nexus-proto (gRPC client)
  ├── nexus-transfer (WorkloadStorageManager + chunked TCP client)
  └── nexus-container-runtime (WorkloadRuntime trait + DockerRuntime via bollard)
```

---

## 2. Confirmed Bugs & Code Findings

| Severity | File & Function | Evidence / Root Cause | Proposed Fix |
|---|---|---|---|
| **HIGH** | `crates/nexus-master/src/main.rs` (assignment loop) | `meta.select_algorithm(&feats)` logs `selected_algo`, but `offer_job_to_eligible_worker` still picks `workers.into_iter().find(...)` (FCFS) without using `selected_algo`. | Pass `selected_algo` (or `Scheduler`) into `offer_job_to_eligible_worker` to select the worker. |
| **HIGH** | `crates/nexus-master/src/assignment_manager.rs` & `result_server.rs` | `WorkerRegistry::reserve_resources` / `release_resources` are not called during live job offer/completion, leaving `reserved_cpu_cores = 0` on the master. | Call `registry.reserve_resources` on offer and `registry.release_resources` on rejection, timeout, offline, or completion. |
| **MEDIUM** | `crates/nexus-master/src/main.rs:474` | Duplicate `"worker"` arm in `handle_cli_command` (`unreachable_patterns` warning). | Remove the duplicate `"worker"` match arm. |
| **MEDIUM** | `crates/nexus-transfer/Cargo.toml:12` | Unused `tracing.workspace = true` dependency warning. | Remove `tracing.workspace = true` from `nexus-transfer/Cargo.toml`. |

---

## 3. Executable & Runtime Support Assessment
- **NEXUS Binaries:** `nexus-master.exe` and `worker.exe` (rename/alias to `nexus-worker.exe` if desired). `worker.exe` is standalone (requires no Rust/Cargo/Python; requires Docker Desktop only for Docker workloads).
- **User Workloads:** Only **Docker container workloads** (`DockerRuntime` via `bollard`) are executed in `nexus-worker`. Native Windows `.exe` workload execution is **not** implemented.

---

## 4. Network, Security & Performance Assessment
- **Security:** Path traversal blocked (`sanitize_relative_path`), Docker containers run non-root (`1000:1000`), `privileged = false`, `network_mode = "none"`, restricted `/nexus/input:ro` and `/nexus/output:rw` binds, no remote shell execution.
- **Performance:** `OnnxMetaScheduler::load` loads the model once at startup. `predict_scores` should be wrapped in `tokio::task::spawn_blocking` under high concurrency.

---

## 5. Prioritized Implementation Roadmap (Awaiting Approval)
1. **Phase 6.1 (Master Reliability):** Wire `selected_algo` into `offer_job_to_eligible_worker`, wire `reserve_resources`/`release_resources` into live assignment/completion, and fix the 2 compiler warnings.
2. **Phase 6.2 (Worker & Release Packaging):** Build `--release --workspace`, verify `worker.exe` standalone portability, and bundle `onnxruntime.dll` + `deployment_v4/` alongside `nexus-master.exe`.
3. **Phase 6.3 (Regression & Stress Testing):** Run `cargo fmt --all -- --check`, `cargo test --workspace`, `cargo build --release --workspace`.
