use std::collections::{HashMap, HashSet, VecDeque};

use nexus_scheduler::algorithms::{compute_upward_ranks, create_scheduler};
use nexus_scheduler::types::JobRequest;
use serde::{Deserialize, Serialize};

use crate::clock::{EventKind, SimulationClock};
use crate::cluster::{SimulatedCluster, SimulatedMachine};
use crate::workload::SimTask;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskExecutionRecord {
    pub algorithm: String,
    pub task_id: String,
    pub machine_id: String,
    pub arrival_s: i64,
    pub start_s: i64,
    pub finish_s: i64,
    pub wait_s: i64,
    pub duration_s: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SimulationMetrics {
    pub algorithm: String,
    pub total_tasks: usize,
    pub completed_tasks: usize,
    pub unschedulable_tasks: usize,
    pub allocation_failures: usize,
    pub makespan_s: i64,
    pub avg_wait_s: f64,
    pub avg_completion_s: f64,
    pub throughput_tasks_per_s: f64,
    pub avg_cpu_utilization_pct: f64,
}

pub struct SimulationOutcome {
    pub metrics: SimulationMetrics,
    pub records: Vec<TaskExecutionRecord>,
    pub worker_busy_seconds: Vec<(String, f64, u32)>,
}

pub fn run_simulation(
    algorithm: &str,
    machines: &[SimulatedMachine],
    tasks: &[SimTask],
) -> Result<SimulationOutcome, String> {
    let scheduler = create_scheduler(algorithm).map_err(|e| e.to_string())?;
    let mut cluster = SimulatedCluster::new(machines.to_vec());

    let min_arrival = tasks.iter().map(|t| t.arrival_time_s).min().unwrap_or(0);
    let mut clock = SimulationClock::new(min_arrival);

    // Precompute DAG upward ranks for HEFT
    let mut compute_costs: HashMap<String, f64> = HashMap::new();
    let mut successors: HashMap<String, Vec<String>> = HashMap::new();
    for t in tasks {
        compute_costs.insert(t.task_id.clone(), t.duration_s as f64);
        for p in &t.parent_task_ids {
            let p_key = format!("{}:{}", t.job_name, p);
            successors.entry(p_key).or_default().push(t.task_id.clone());
        }
    }
    let upward_ranks = compute_upward_ranks(&compute_costs, &successors, 1.0);

    for (idx, t) in tasks.iter().enumerate() {
        clock.schedule(t.arrival_time_s, EventKind::TaskArrival { task_idx: idx });
    }

    let mut ready_queue: VecDeque<usize> = VecDeque::new();
    let mut waiting_deps: Vec<usize> = Vec::new();
    let mut completed_keys: HashSet<(String, String)> = HashSet::new();
    let mut start_times: Vec<i64> = vec![0; tasks.len()];
    let mut records: Vec<TaskExecutionRecord> = Vec::new();
    let mut allocation_failures: usize = 0;

    while let Some(now_s) = clock.peek_time_s() {
        while clock.peek_time_s() == Some(now_s) {
            let Some(ev) = clock.pop_next() else {
                break;
            };
            match ev.kind {
                EventKind::TaskArrival { task_idx } => {
                    let t = &tasks[task_idx];
                    if deps_satisfied(t, &completed_keys) {
                        ready_queue.push_back(task_idx);
                    } else {
                        waiting_deps.push(task_idx);
                    }
                }
                EventKind::TaskComplete {
                    task_idx,
                    machine_id,
                } => {
                    let t = &tasks[task_idx];
                    let st = start_times[task_idx];
                    let actual_total_s = (clock.now_s() - st).max(1);
                    cluster.release(
                        &machine_id,
                        t.cpu_cores_required,
                        t.mem_normalized_required,
                        actual_total_s,
                    );
                    completed_keys.insert((t.job_name.clone(), t.task_name.clone()));

                    records.push(TaskExecutionRecord {
                        algorithm: algorithm.to_string(),
                        task_id: t.task_id.clone(),
                        machine_id,
                        arrival_s: t.arrival_time_s,
                        start_s: st,
                        finish_s: clock.now_s(),
                        wait_s: st - t.arrival_time_s,
                        duration_s: actual_total_s,
                    });

                    // Promote any tasks whose dependencies are now satisfied
                    let mut still_waiting = Vec::new();
                    for w_idx in waiting_deps.drain(..) {
                        if deps_satisfied(&tasks[w_idx], &completed_keys) {
                            ready_queue.push_back(w_idx);
                        } else {
                            still_waiting.push(w_idx);
                        }
                    }
                    waiting_deps = still_waiting;
                }
            }
        }

        // Try scheduling ready tasks as a batch
        let mut batch_reqs = Vec::new();
        let mut batch_indices = Vec::new();
        let mut idx_by_job_id = HashMap::new();
        while let Some(task_idx) = ready_queue.pop_front() {
            let t = &tasks[task_idx];
            idx_by_job_id.insert(t.task_id.clone(), task_idx);
            batch_indices.push(task_idx);
            batch_reqs.push(JobRequest {
                job_id: t.task_id.clone(),
                workload_id: "alibaba_batch".to_string(),
                priority: 1,
                cpu_cores_required: t.cpu_cores_required,
                ram_mb_required: t.mem_normalized_required,
                gpu_required: false,
                required_os: None,
                required_arch: None,
                required_runtime: None,
                input_size_bytes: t.mem_normalized_required * 100_000,
                deadline_ms: None,
            });
        }

        let snapshots = cluster.to_worker_snapshots();
        let selections = scheduler.select_batch(&batch_reqs, &snapshots, Some(&upward_ranks));
        let mut assigned_indices = HashSet::new();

        for sel in selections {
            if let Some(&task_idx) = idx_by_job_id.get(&sel.job_id) {
                let t = &tasks[task_idx];
                if cluster
                    .reserve(
                        &sel.selected_worker_id,
                        t.cpu_cores_required,
                        t.mem_normalized_required,
                    )
                    .is_ok()
                {
                    assigned_indices.insert(task_idx);
                    let (m_cores, m_mbps, m_lat) = snapshots
                        .iter()
                        .find(|w| w.worker_id == sel.selected_worker_id)
                        .map(|w| (w.cpu_cores, w.network_mbps, w.latency_ms))
                        .unwrap_or((4, 1000.0, 1.0));
                    let input_bytes = (t.mem_normalized_required * 100_000) as f64;
                    let transfer_s = ((m_lat / 1000.0)
                        + (input_bytes / (m_mbps.max(1.0) * 125_000.0)))
                        .round() as i64;
                    let exec_s = ((t.duration_s as f64) * (4.0 / (m_cores.max(1) as f64)))
                        .round()
                        .max(1.0) as i64;
                    let total_run_s = (transfer_s + exec_s).max(1);

                    start_times[task_idx] = clock.now_s();
                    clock.schedule(
                        clock.now_s() + total_run_s,
                        EventKind::TaskComplete {
                            task_idx,
                            machine_id: sel.selected_worker_id,
                        },
                    );
                } else {
                    allocation_failures += 1;
                }
            }
        }

        for task_idx in batch_indices {
            if !assigned_indices.contains(&task_idx) {
                allocation_failures += 1;
                ready_queue.push_back(task_idx);
            }
        }
    }

    let makespan_s = (clock.now_s() - min_arrival).max(1);
    let completed = records.len();
    let total_wait: i64 = records.iter().map(|r| r.wait_s).sum();
    let total_comp: i64 = records.iter().map(|r| r.finish_s - r.arrival_s).sum();

    let total_cluster_cpu_s: f64 = cluster
        .machines()
        .iter()
        .map(|m| (m.cpu_cores as f64) * (makespan_s as f64))
        .sum();
    let total_busy_cpu_s: f64 = cluster.machines().iter().map(|m| m.busy_cpu_seconds).sum();

    let worker_busy_seconds = cluster
        .machines()
        .iter()
        .map(|m| (m.machine_id.clone(), m.busy_cpu_seconds, m.cpu_cores))
        .collect();

    Ok(SimulationOutcome {
        metrics: SimulationMetrics {
            algorithm: algorithm.to_string(),
            total_tasks: tasks.len(),
            completed_tasks: completed,
            unschedulable_tasks: tasks.len().saturating_sub(completed),
            allocation_failures,
            makespan_s,
            avg_wait_s: if completed > 0 {
                total_wait as f64 / completed as f64
            } else {
                0.0
            },
            avg_completion_s: if completed > 0 {
                total_comp as f64 / completed as f64
            } else {
                0.0
            },
            throughput_tasks_per_s: completed as f64 / (makespan_s as f64),
            avg_cpu_utilization_pct: if total_cluster_cpu_s > 0.0 {
                (total_busy_cpu_s / total_cluster_cpu_s) * 100.0
            } else {
                0.0
            },
        },
        records,
        worker_busy_seconds,
    })
}

fn deps_satisfied(t: &SimTask, completed: &HashSet<(String, String)>) -> bool {
    if t.is_independent {
        return true;
    }
    // Check if any parent task ID is not yet completed (best-effort within loaded job)
    t.parent_task_ids.iter().all(|p| {
        completed
            .iter()
            .any(|(j, tn)| j == &t.job_name && tn.contains(p))
    })
}
