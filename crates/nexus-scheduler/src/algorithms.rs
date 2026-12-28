use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::Utc;

use crate::estimator::RuntimeEstimator;
use crate::types::{
    filter_eligible_workers, JobRequest, SchedulingError, WorkerSelection, WorkerSnapshot,
};

pub trait Scheduler: Send + Sync {
    fn name(&self) -> &'static str;
    fn select_worker(
        &self,
        job: &JobRequest,
        workers: &[WorkerSnapshot],
    ) -> Result<WorkerSelection, SchedulingError>;

    /// Batch-level scheduling: assigns as many ready jobs as possible while updating
    /// temporary worker reservations and queue wait times between assignments.
    fn select_batch(
        &self,
        jobs: &[JobRequest],
        workers: &[WorkerSnapshot],
        _upward_ranks: Option<&HashMap<String, f64>>,
    ) -> Vec<WorkerSelection> {
        let mut sim_workers = workers.to_vec();
        let mut selections = Vec::new();
        for job in jobs {
            if let Ok(sel) = self.select_worker(job, &sim_workers) {
                if let Some(w) = sim_workers
                    .iter_mut()
                    .find(|w| w.worker_id == sel.selected_worker_id)
                {
                    w.reserved_cpu_cores += job.cpu_cores_required;
                    w.reserved_ram_mb += job.ram_mb_required;
                    w.queue_wait_ms += sel.estimated_compute_ms;
                }
                selections.push(sel);
            }
        }
        selections
    }
}

/// Computes HEFT upward ranks: rank_u(i) = w_i + max_{j in succ(i)} (c_ij + rank_u(j)).
pub fn compute_upward_ranks(
    compute_costs: &HashMap<String, f64>,
    successors: &HashMap<String, Vec<String>>,
    comm_cost: f64,
) -> HashMap<String, f64> {
    fn dfs(
        node: &str,
        compute_costs: &HashMap<String, f64>,
        successors: &HashMap<String, Vec<String>>,
        comm_cost: f64,
        memo: &mut HashMap<String, f64>,
    ) -> f64 {
        if let Some(&v) = memo.get(node) {
            return v;
        }
        let w = *compute_costs.get(node).unwrap_or(&1.0);
        let max_succ = successors
            .get(node)
            .map(|succs| {
                succs
                    .iter()
                    .map(|s| comm_cost + dfs(s, compute_costs, successors, comm_cost, memo))
                    .fold(0.0_f64, f64::max)
            })
            .unwrap_or(0.0);
        let rank = w + max_succ;
        memo.insert(node.to_string(), rank);
        rank
    }

    let mut memo = HashMap::new();
    for k in compute_costs.keys() {
        dfs(k, compute_costs, successors, comm_cost, &mut memo);
    }
    memo
}

fn build_selection(
    algo: &str,
    job: &JobRequest,
    selected: &WorkerSnapshot,
    eligible: &[WorkerSnapshot],
    rejected: Vec<(String, String)>,
    estimator: &RuntimeEstimator,
) -> WorkerSelection {
    let compute = estimator.estimate_compute_ms(job, selected);
    let transfer = estimator.estimate_transfer_ms(job, selected);
    let total = selected.queue_wait_ms + transfer + compute;
    WorkerSelection {
        job_id: job.job_id.clone(),
        selected_worker_id: selected.worker_id.clone(),
        algorithm: algo.to_string(),
        eligible_workers: eligible.iter().map(|w| w.worker_id.clone()).collect(),
        rejected_workers: rejected,
        estimated_compute_ms: compute,
        estimated_transfer_ms: transfer,
        estimated_completion_ms: total,
        timestamp_utc: Utc::now(),
    }
}

/// A. First Come First Served: selects the first eligible worker.
#[derive(Debug, Default)]
pub struct FcfsScheduler {
    pub estimator: RuntimeEstimator,
}

impl Scheduler for FcfsScheduler {
    fn name(&self) -> &'static str {
        "fcfs"
    }

    fn select_worker(
        &self,
        job: &JobRequest,
        workers: &[WorkerSnapshot],
    ) -> Result<WorkerSelection, SchedulingError> {
        let res = filter_eligible_workers(job, workers);
        let selected = res.eligible.first().ok_or_else(|| {
            SchedulingError::NoEligibleWorkers(format!("No eligible worker for '{}'", job.job_id))
        })?;
        Ok(build_selection(
            self.name(),
            job,
            selected,
            &res.eligible,
            res.rejected,
            &self.estimator,
        ))
    }

    fn select_batch(
        &self,
        jobs: &[JobRequest],
        workers: &[WorkerSnapshot],
        upward_ranks: Option<&HashMap<String, f64>>,
    ) -> Vec<WorkerSelection> {
        let mut order: Vec<usize> = (0..jobs.len()).collect();
        if let Some(ranks) = upward_ranks {
            order.sort_by(|&a, &b| {
                let ra = ranks.get(&jobs[a].job_id).copied().unwrap_or(0.0);
                let rb = ranks.get(&jobs[b].job_id).copied().unwrap_or(0.0);
                rb.partial_cmp(&ra).unwrap_or(std::cmp::Ordering::Equal)
            });
        }
        let mut sim_workers = workers.to_vec();
        let mut selections = Vec::new();
        for idx in order {
            let job = &jobs[idx];
            if let Ok(sel) = self.select_worker(job, &sim_workers) {
                if let Some(w) = sim_workers
                    .iter_mut()
                    .find(|w| w.worker_id == sel.selected_worker_id)
                {
                    w.reserved_cpu_cores += job.cpu_cores_required;
                    w.reserved_ram_mb += job.ram_mb_required;
                    w.queue_wait_ms += sel.estimated_compute_ms;
                }
                selections.push(sel);
            }
        }
        selections
    }
}

/// B. Round Robin: rotates across eligible workers, skipping offline/ineligible ones.
#[derive(Debug, Default)]
pub struct RoundRobinScheduler {
    cursor: AtomicUsize,
    pub estimator: RuntimeEstimator,
}

impl Scheduler for RoundRobinScheduler {
    fn name(&self) -> &'static str {
        "round-robin"
    }

    fn select_worker(
        &self,
        job: &JobRequest,
        workers: &[WorkerSnapshot],
    ) -> Result<WorkerSelection, SchedulingError> {
        let res = filter_eligible_workers(job, workers);
        if res.eligible.is_empty() {
            return Err(SchedulingError::NoEligibleWorkers(format!(
                "No eligible worker for '{}'",
                job.job_id
            )));
        }
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) % res.eligible.len();
        let selected = &res.eligible[idx];
        Ok(build_selection(
            self.name(),
            job,
            selected,
            &res.eligible,
            res.rejected,
            &self.estimator,
        ))
    }

    fn select_batch(
        &self,
        jobs: &[JobRequest],
        workers: &[WorkerSnapshot],
        upward_ranks: Option<&HashMap<String, f64>>,
    ) -> Vec<WorkerSelection> {
        let mut order: Vec<usize> = (0..jobs.len()).collect();
        if let Some(ranks) = upward_ranks {
            order.sort_by(|&a, &b| {
                let ra = ranks.get(&jobs[a].job_id).copied().unwrap_or(0.0);
                let rb = ranks.get(&jobs[b].job_id).copied().unwrap_or(0.0);
                rb.partial_cmp(&ra).unwrap_or(std::cmp::Ordering::Equal)
            });
        }
        let mut sim_workers = workers.to_vec();
        let mut selections = Vec::new();
        for idx in order {
            let job = &jobs[idx];
            if let Ok(sel) = self.select_worker(job, &sim_workers) {
                if let Some(w) = sim_workers
                    .iter_mut()
                    .find(|w| w.worker_id == sel.selected_worker_id)
                {
                    w.reserved_cpu_cores += job.cpu_cores_required;
                    w.reserved_ram_mb += job.ram_mb_required;
                    w.queue_wait_ms += sel.estimated_compute_ms;
                }
                selections.push(sel);
            }
        }
        selections
    }
}

/// C. Min-Min: selects the worker minimizing earliest completion time.
#[derive(Debug, Default)]
pub struct MinMinScheduler {
    pub estimator: RuntimeEstimator,
}

impl Scheduler for MinMinScheduler {
    fn name(&self) -> &'static str {
        "min-min"
    }

    fn select_worker(
        &self,
        job: &JobRequest,
        workers: &[WorkerSnapshot],
    ) -> Result<WorkerSelection, SchedulingError> {
        let res = filter_eligible_workers(job, workers);
        let selected = res
            .eligible
            .iter()
            .min_by(|a, b| {
                self.estimator
                    .estimate_total_ms(job, a)
                    .partial_cmp(&self.estimator.estimate_total_ms(job, b))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .ok_or_else(|| {
                SchedulingError::NoEligibleWorkers(format!(
                    "No eligible worker for '{}'",
                    job.job_id
                ))
            })?;
        Ok(build_selection(
            self.name(),
            job,
            selected,
            &res.eligible,
            res.rejected,
            &self.estimator,
        ))
    }

    fn select_batch(
        &self,
        jobs: &[JobRequest],
        workers: &[WorkerSnapshot],
        _upward_ranks: Option<&HashMap<String, f64>>,
    ) -> Vec<WorkerSelection> {
        let mut sim_workers = workers.to_vec();
        let mut remaining: Vec<usize> = (0..jobs.len()).collect();
        let mut selections = Vec::new();

        while !remaining.is_empty() {
            let mut best_choice: Option<(usize, usize, f64, WorkerSelection)> = None;
            for (rem_pos, &job_idx) in remaining.iter().enumerate() {
                let job = &jobs[job_idx];
                if let Ok(sel) = self.select_worker(job, &sim_workers) {
                    if best_choice
                        .as_ref()
                        .map(|b| sel.estimated_completion_ms < b.2)
                        .unwrap_or(true)
                    {
                        best_choice = Some((rem_pos, job_idx, sel.estimated_completion_ms, sel));
                    }
                }
            }
            let Some((rem_pos, job_idx, _, sel)) = best_choice else {
                break;
            };
            let job = &jobs[job_idx];
            if let Some(w) = sim_workers
                .iter_mut()
                .find(|w| w.worker_id == sel.selected_worker_id)
            {
                w.reserved_cpu_cores += job.cpu_cores_required;
                w.reserved_ram_mb += job.ram_mb_required;
                w.queue_wait_ms += sel.estimated_compute_ms;
            }
            selections.push(sel);
            remaining.remove(rem_pos);
        }
        selections
    }
}
/// for a single job, selects the worker minimizing its completion time.
#[derive(Debug, Default)]
pub struct MaxMinScheduler {
    pub estimator: RuntimeEstimator,
}

impl Scheduler for MaxMinScheduler {
    fn name(&self) -> &'static str {
        "max-min"
    }

    fn select_worker(
        &self,
        job: &JobRequest,
        workers: &[WorkerSnapshot],
    ) -> Result<WorkerSelection, SchedulingError> {
        let res = filter_eligible_workers(job, workers);
        let selected = res
            .eligible
            .iter()
            .min_by(|a, b| {
                self.estimator
                    .estimate_total_ms(job, a)
                    .partial_cmp(&self.estimator.estimate_total_ms(job, b))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .ok_or_else(|| {
                SchedulingError::NoEligibleWorkers(format!(
                    "No eligible worker for '{}'",
                    job.job_id
                ))
            })?;
        Ok(build_selection(
            self.name(),
            job,
            selected,
            &res.eligible,
            res.rejected,
            &self.estimator,
        ))
    }

    fn select_batch(
        &self,
        jobs: &[JobRequest],
        workers: &[WorkerSnapshot],
        _upward_ranks: Option<&HashMap<String, f64>>,
    ) -> Vec<WorkerSelection> {
        let mut sim_workers = workers.to_vec();
        let mut remaining: Vec<usize> = (0..jobs.len()).collect();
        let mut selections = Vec::new();

        while !remaining.is_empty() {
            let mut best_choice: Option<(usize, usize, f64, WorkerSelection)> = None;
            for (rem_pos, &job_idx) in remaining.iter().enumerate() {
                let job = &jobs[job_idx];
                if let Ok(sel) = self.select_worker(job, &sim_workers) {
                    if best_choice
                        .as_ref()
                        .map(|b| sel.estimated_completion_ms > b.2)
                        .unwrap_or(true)
                    {
                        best_choice = Some((rem_pos, job_idx, sel.estimated_completion_ms, sel));
                    }
                }
            }
            let Some((rem_pos, job_idx, _, sel)) = best_choice else {
                break;
            };
            let job = &jobs[job_idx];
            if let Some(w) = sim_workers
                .iter_mut()
                .find(|w| w.worker_id == sel.selected_worker_id)
            {
                w.reserved_cpu_cores += job.cpu_cores_required;
                w.reserved_ram_mb += job.ram_mb_required;
                w.queue_wait_ms += sel.estimated_compute_ms;
            }
            selections.push(sel);
            remaining.remove(rem_pos);
        }
        selections
    }
}
/// Computes Earliest Finish Time (EFT = EST + transfer + compute) on each eligible worker
/// and selects the worker with the minimum EFT.
#[derive(Debug, Default)]
pub struct HeftScheduler {
    pub estimator: RuntimeEstimator,
}

impl Scheduler for HeftScheduler {
    fn name(&self) -> &'static str {
        "heft"
    }

    fn select_worker(
        &self,
        job: &JobRequest,
        workers: &[WorkerSnapshot],
    ) -> Result<WorkerSelection, SchedulingError> {
        let res = filter_eligible_workers(job, workers);
        let selected = res
            .eligible
            .iter()
            .min_by(|a, b| {
                self.estimator
                    .estimate_total_ms(job, a)
                    .partial_cmp(&self.estimator.estimate_total_ms(job, b))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .ok_or_else(|| {
                SchedulingError::NoEligibleWorkers(format!(
                    "No eligible worker for '{}'",
                    job.job_id
                ))
            })?;
        Ok(build_selection(
            self.name(),
            job,
            selected,
            &res.eligible,
            res.rejected,
            &self.estimator,
        ))
    }

    fn select_batch(
        &self,
        jobs: &[JobRequest],
        workers: &[WorkerSnapshot],
        upward_ranks: Option<&HashMap<String, f64>>,
    ) -> Vec<WorkerSelection> {
        let mut order: Vec<usize> = (0..jobs.len()).collect();
        if let Some(ranks) = upward_ranks {
            order.sort_by(|&a, &b| {
                let ra = ranks.get(&jobs[a].job_id).copied().unwrap_or(0.0);
                let rb = ranks.get(&jobs[b].job_id).copied().unwrap_or(0.0);
                rb.partial_cmp(&ra).unwrap_or(std::cmp::Ordering::Equal)
            });
        }
        let mut sim_workers = workers.to_vec();
        let mut selections = Vec::new();
        for idx in order {
            let job = &jobs[idx];
            if let Ok(sel) = self.select_worker(job, &sim_workers) {
                if let Some(w) = sim_workers
                    .iter_mut()
                    .find(|w| w.worker_id == sel.selected_worker_id)
                {
                    w.reserved_cpu_cores += job.cpu_cores_required;
                    w.reserved_ram_mb += job.ram_mb_required;
                    w.queue_wait_ms += sel.estimated_compute_ms;
                }
                selections.push(sel);
            }
        }
        selections
    }
}

pub fn create_scheduler(name: &str) -> Result<Box<dyn Scheduler>, SchedulingError> {
    match name.to_ascii_lowercase().as_str() {
        "fcfs" => Ok(Box::new(FcfsScheduler::default())),
        "round-robin" => Ok(Box::new(RoundRobinScheduler::default())),
        "min-min" => Ok(Box::new(MinMinScheduler::default())),
        "max-min" => Ok(Box::new(MaxMinScheduler::default())),
        "heft" => Ok(Box::new(HeftScheduler::default())),
        other => Err(SchedulingError::InvalidConfiguration(format!(
            "Unknown scheduler '{}'. Valid options: fcfs, round-robin, min-min, max-min, heft",
            other
        ))),
    }
}
