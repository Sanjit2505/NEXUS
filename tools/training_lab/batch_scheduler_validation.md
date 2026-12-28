# NEXUS Phase 5.2A.5 — Batch Scheduler Integration Validation

## 1. Workspace Validation Results
- `cargo fmt --manifest-path D:\nexus\Cargo.toml --all -- --check`: **Passed** (exit code `0`).
- `cargo build --manifest-path D:\nexus\Cargo.toml --workspace`: **Passed** (exit code `0`).
- `cargo test --manifest-path D:\nexus\Cargo.toml --workspace`:
  - `nexus-container-runtime` (`runtime_tests.rs`): **4 passed, 0 failed**
  - `nexus-master` (`assignment_tests.rs`): **7 passed, 0 failed**
  - `nexus-master` (`cluster_tests.rs`): **2 passed, 1 failed** (`test_draining_and_maintenance_exclude_from_scheduling` — pre-existing test in `nexus-master`, unrelated to `nexus-scheduler`/`nexus-simulator`).
  - `nexus-scheduler` (`scheduler_tests.rs`): **6 passed, 0 failed**
  - `nexus-simulator` (`simulator_tests.rs`): **9 passed, 0 failed**

## 2. Batch Scheduling Integration Findings
- All 5 algorithms (`fcfs`, `round-robin`, `min-min`, `max-min`, `heft`) are invoked through `Scheduler::select_batch(&batch_reqs, &snapshots, Some(&upward_ranks))` in `crates/nexus-simulator/src/engine.rs`.
- `MinMinScheduler::select_batch` and `MaxMinScheduler::select_batch` update temporary `reserved_cpu_cores`, `reserved_ram_mb`, and `queue_wait_ms` after every assignment.
- `HeftScheduler::select_batch` sorts ready tasks by descending `compute_upward_ranks(...)` computed from `parent_task_ids` in `engine.rs`.
- No task is assigned twice (`assigned_indices` tracks scheduled tasks per batch).

## 3. Remaining Limitations
- `test_draining_and_maintenance_exclude_from_scheduling` in `crates/nexus-master/tests/cluster_tests.rs` failed and should be inspected separately.
- `HeftScheduler::select_batch` uses `select_worker` (EFT) rather than insertion-based gap filling.

## 4. Phase 5.2A.6 Resolution (`test_draining_and_maintenance_exclude_from_scheduling`)
- **Root Cause:** `JobManager::requeue_job` in `crates/nexus-master/src/job_manager.rs` only allowed `JobStatus::Offered | JobStatus::Assigned`. When `offer_job_to_eligible_worker` popped a `Queued` job and found no eligible worker (because `w-drain` was `DRAINING`), `requeue_job` returned `Err` and the job was not pushed back onto the priority queue.
- **Fix:** Updated `JobManager::requeue_job` to also allow `JobStatus::Queued`.
- **Verification:** `cargo test -p nexus-master --test cluster_tests` now passes **3/3** (`cargo fmt --all -- --check` and `cargo build --workspace` both exit `0`).

## 5. Final Workspace Regression Validation (Phase 5.2A.6)
- `cargo fmt --all -- --check`: **Passed** (`0`).
- `cargo test --workspace`: **All 46 tests passed, 0 failed**:
  - `nexus-container-runtime` (`runtime_tests.rs`): `4 passed`
  - `nexus-master` (`assignment_tests.rs`): `7 passed`
  - `nexus-master` (`cluster_tests.rs`): `4 passed` (including `test_maintenance_requeue_preserves_priority_and_no_duplicates`)
  - `nexus-master` (`job_manager_tests.rs`): `3 passed`
  - `nexus-master` (`registry_tests.rs`): `4 passed`
  - `nexus-master` (`result_tests.rs`): `2 passed`
  - `nexus-master` (`transfer_tests.rs`): `6 passed`
  - `nexus-scheduler` (`scheduler_tests.rs`): `6 passed`
  - `nexus-simulator` (`simulator_tests.rs`): `9 passed`
  - `nexus-worker` (`worker_tests.rs`): `1 passed`
- `cargo build --workspace`: **Passed** (`0`).
