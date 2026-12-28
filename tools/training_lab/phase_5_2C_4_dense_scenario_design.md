# NEXUS Phase 5.2C.4 — Approach C Implementation Design (`scenarios_v3` & `artifacts_v3`)

## 1. Answers Verified from Source Code

1. **What `arrival_scale = 0.0` does mathematically (`scenarios.rs:106`):**
   ```rust
   t2.arrival_time_s = min_arr + (((t.arrival_time_s - min_arr) as f64) * scale) as i64;
   ```
   - Example: If `min_arr = 87076` and tasks arrive at `[87076, 87100, 90000]`, at `scale = 0.0` all three become `87076 + 0 = 87076`.
2. **Does it cause simultaneous readiness in `engine.rs`?**
   - **Important code finding (`engine.rs:82`):** `while let Some(ev) = clock.pop_next()` currently pops **one** `TaskArrival` event per loop iteration and immediately calls `scheduler.select_batch(...)` before popping the next `TaskArrival` at the same timestamp.
   - **Required fix:** Add `SimulationClock::peek_time_s(&self) -> Option<i64>` and drain all events at `now_s` before invoking `scheduler.select_batch(...)`.
3. **Worker CPU profiles without modifying Alibaba `machines.parquet`:**
   - Construct in-memory `SimulatedMachine`s with NEXUS worker core counts `[4, 8, 16]` (and heterogeneous network speeds `[1000.0, 250.0, 50.0]` Mbps, latencies `[2.0, 10.0, 25.0]` ms) in `main.rs` / `scenarios.rs`.
4. **Realistic burst-arrival patterns:**
   - Use 4 burst-oriented scales: `Low (0.01)`, `Medium (0.002)`, `High (0.0005)`, and `Burst (0.0)` so tasks overlap within seconds/minutes rather than spanning 8 days.
5. **Interaction of CPU capacity, demands, reservations, and queueing:**
   - With `2, 4, 8` workers of `4, 8, 16` cores (`8–128` total cores) and `200–500` tasks (`1–4` cores each), `cluster.reserve(...)` saturates worker cores, holding remaining tasks in `ready_queue` (`wait_s = start_s - arrival_s`) until `TaskComplete` calls `cluster.release(...)`.

---

## 2. Proposed Implementation Design (Pending Approval)

- **Affected Files:**
  - `crates/nexus-simulator/src/clock.rs`: Add `peek_time_s(&self) -> Option<i64>`.
  - `crates/nexus-simulator/src/engine.rs`: Drain all events at `now_s` before calling `scheduler.select_batch(...)`.
  - `crates/nexus-simulator/src/scenarios.rs`: Support `NexusWorkerProfile` (`4, 8, 16` cores) without altering `machines.parquet`.
  - `crates/nexus-simulator/src/main.rs`: Add `--nexus-v3` mode writing to `datasets/external/alibaba_2018/simulation/scenarios_v3/master_scenario_manifest.json`.
  - `tools/training_lab/dataset_builder.py`: Build `tools/training_lab/artifacts_v3/`.
- **New Tests:**
  - Verify `engine.rs` drains simultaneous `TaskArrival` events into a single `select_batch` call.
  - Verify `MinMin`, `MaxMin`, and `HEFT` produce distinct selections on a simultaneous burst.
