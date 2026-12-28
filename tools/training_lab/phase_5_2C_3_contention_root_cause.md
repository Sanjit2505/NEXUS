# NEXUS Phase 5.2C.3 — Dense Contention Root Cause Investigation

## 1. Root-Cause Answers (Verified from Source & `scenarios_v2` Manifest)

1. **Why workers retain 96 CPU cores:**
   - `crates/nexus-simulator/src/workload.rs` (`load_machines_bounded`) reads `cpu_num` directly from `machines.parquet` (`machine_meta.csv`), where Alibaba cluster machines have `96` logical cores.
   - `crates/nexus-simulator/src/scenarios.rs` (`prepare_scenario_inputs`) only divides `cpu_cores` by `factor ∈ {1, 2, 3}` when `WorkerProfile::Heterogeneous` is set (`Homogeneous` keeps all `96` cores). Across `scenarios_v2`, `total_cpu_capacity` is `min=80, median=328, max=768` cores.
2. **CPU unit compatibility:**
   - `machines.parquet.cpu_num` is in logical cores (`96`).
   - `tasks.parquet.plan_cpu` uses `100 = 1 core`; `load_tasks_window` converts it via `(plan_cpu / 100.0).ceil().max(1.0) as u32`, so both are in **logical cores**.
3. **Concurrent execution, reservation, queue waiting, and completion:**
   - Verified in `crates/nexus-simulator/src/engine.rs`: `cluster.reserve(...)` decrements free CPU/memory, `clock.schedule(now + total_run_s, TaskComplete)` models concurrent execution, unallocated tasks stay in `ready_queue` (`wait_s = start_s - arrival_s`), and `TaskComplete` calls `cluster.release(...)`.
4. **Why arrivals do not create bursts:**
   - `tasks.parquet` windows span up to `691,171` seconds (8 days). Even at `ContentionLevel::Extreme` (`arrival_scale = 0.001`), `arrival_span_s` in `scenarios_v2` has `min=560s, median=88,452s, max=691,171s`. Tasks lasting `1–20s` rarely overlap on `80–768` cores.
5. **What `arrival_scale = 0.0` means:**
   - In `prepare_scenario_inputs`: `t2.arrival_time_s = min_arr + (((t.arrival_time_s - min_arr) as f64) * scale) as i64`. At `0.0`, all tasks receive `arrival_time_s = min_arr`, forming a true simultaneous burst at `t = min_arr`.
6. **Simulating worker hardware profiles independently of Alibaba `machines.parquet`:**
   - Yes—`SimulatedMachine::new(id, cpu_cores, mem_normalized)` is constructed in memory in `scenarios.rs` / `main.rs`, leaving `machines.parquet` and raw CSVs untouched.
7. **Why FCFS has 417 / 432 wins:**
   - `423 / 432` (`97.92%`) scenarios are ties. `evaluate_scenario` sorts `["fcfs", "round-robin", "min-min", "max-min", "heft"]` by $J$ ascending and assigns `winning_algorithm = ranked[0]`, so `fcfs` is selected by list-order tie-breaking on `417` tied scenarios. On the `9` unique-winner scenarios, **`max-min` won 7** and **`min-min` won 2**.
8. **Why Min-Min, Max-Min, and HEFT rarely produce unique wins:**
   - Without simultaneous bursts or tight CPU/RAM capacity, `ready_queue` usually holds only 1 task per tick (`select_batch` degenerates to single-task `select_worker`), so Min-Min, Max-Min, and HEFT make identical choices.

---

## 2. Comparison of Approaches

| Criterion | A. Keep 96-core Alibaba machines + burst arrivals | B. Realistic NEXUS worker profiles (4, 8, 16 cores) + original arrivals | C. Realistic NEXUS worker profiles (4, 8, 16 cores) + burst arrivals |
|---|---|---|---|
| **Realism** | Matches datacenter nodes, not NEXUS laptops/edge | Matches NEXUS laptops, but sparse 8-day arrivals still lack contention | Matches NEXUS multi-laptop LAN clusters under real batch bursts |
| **Implementation Impact** | Low (`arrival_scale` only) | Low (worker profile builder only) | Low–Medium (both worker profiles + burst/sub-window arrivals) |
| **Experimental Validity** | High for datacenter, weak for laptop clusters | Preserves trace timestamps, low contention | High for NEXUS meta-scheduler training; preserves raw trace |
| **Expected Limitations** | Still requires ~500+ concurrent tasks to saturate 192+ cores | Long idle gaps between tasks | Arrival compression is synthetic relative to 8-day trace |

**Recommendation:** **Approach C** (realistic NEXUS worker profiles of `4–16` cores + burst-arrival / tight-window workloads), keeping raw and `scenarios_v2` datasets untouched in a new `scenarios_v3` output.
