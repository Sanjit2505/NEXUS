# NEXUS Phase 6.1 — Master Reliability Fixes

## 1. Summary

Both HIGH-severity bugs identified in `reports/phase_6_0_complete_codebase_audit.md` have been resolved:

1. **Bug 1 (AI Meta-Scheduler Decision Not Applied):**
   - `AssignmentManager::offer_job_with_scheduler` now routes worker selection through `nexus_scheduler::algorithms::create_scheduler(scheduler_name)` (with deterministic fallback to `"fcfs"` if an unknown name is passed).
   - `crates/nexus-master/src/main.rs` passes `chosen_algo` (the ONNX-predicted `selected_algo` when `--ai-meta-scheduler` is enabled and inference succeeds, or `--scheduler` fallback otherwise) into `offer_job_with_scheduler`.
   - `AssignmentManager::offer_job_to_eligible_worker` is preserved as a backward-compatible wrapper delegating to `offer_job_with_scheduler(..., "fcfs")`.

2. **Bug 2 (Missing Resource Reservation Lifecycle):**
   - `AssignmentRecord` now tracks `cpu_cores: u32` and `ram_mb: u64`.
   - `AssignmentManager::offer_job_with_scheduler` calls `registry.reserve_resources(...)` before transitioning the job to `Offered`, and rolls back the reservation if status transition or directive stream delivery fails.
   - Added `AssignmentManager::release_job_resources(&self, job_id: &str, registry: &WorkerRegistry)` which atomically removes the `active_by_job` entry and releases resources once (idempotent on duplicate calls).
   - Added `_with_registry` lifecycle variants (`handle_offer_response_with_registry`, `handle_job_acknowledgement_with_registry`, `check_assignment_timeouts_with_registry`, `handle_worker_offline_with_registry`) wired into `main.rs` and `server.rs`.
   - `crates/nexus-master/src/result_server.rs` (`run_result_server_with_registry` / `handle_result_client_with_registry`) releases reserved resources when a job transitions to `Completed` or `Failed`.

## 2. Files Modified

- `D:\nexus\crates\nexus-master\src\assignment_manager.rs`
- `D:\nexus\crates\nexus-master\src\main.rs`
- `D:\nexus\crates\nexus-master\src\server.rs`
- `D:\nexus\crates\nexus-master\src\result_server.rs`
- `D:\nexus\crates\nexus-master\tests\assignment_tests.rs`

## 3. Verification Results

Executed on `D:\nexus\Cargo.toml`:
- `cargo fmt --manifest-path D:\nexus\Cargo.toml --all -- --check` — **passed** (exit code 0)
- `cargo test --manifest-path D:\nexus\Cargo.toml --workspace` — **passed** (exit code 0; includes new `test_resource_reservation_and_idempotent_release_lifecycle` and `test_scheduler_algorithm_routing_uses_selected_algorithm` in `assignment_tests.rs`, 9/9 passed)
- `cargo build --manifest-path D:\nexus\Cargo.toml --workspace` — **passed** (exit code 0)
- `cargo build --manifest-path D:\nexus\Cargo.toml --release --workspace` — **passed** (exit code 0)
