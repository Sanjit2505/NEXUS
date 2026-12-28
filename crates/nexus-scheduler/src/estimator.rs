use serde::{Deserialize, Serialize};

use crate::types::{JobRequest, WorkerSnapshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceRecord {
    pub workload_id: String,
    pub worker_id: String,
    pub cpu_cores: u32,
    pub input_size_bytes: u64,
    pub duration_ms: f64,
    pub success: bool,
}

#[derive(Debug, Clone, Default)]
pub struct RuntimeEstimator {
    history: Vec<PerformanceRecord>,
}

impl RuntimeEstimator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&mut self, rec: PerformanceRecord) {
        self.history.push(rec);
    }

    /// Estimates computation time in ms using historical measurements if available,
    /// otherwise an analytical model based on input size, requested cores, and contention.
    pub fn estimate_compute_ms(&self, job: &JobRequest, worker: &WorkerSnapshot) -> f64 {
        let matching: Vec<&PerformanceRecord> = self
            .history
            .iter()
            .filter(|r| {
                r.success && r.workload_id == job.workload_id && r.worker_id == worker.worker_id
            })
            .collect();

        if !matching.is_empty() {
            let sum: f64 = matching.iter().map(|r| r.duration_ms).sum();
            return sum / (matching.len() as f64);
        }

        let base_ms = 50.0 + (job.input_size_bytes as f64 / 10_000.0);
        let core_factor = (job.cpu_cores_required.max(1) as f64).sqrt();
        let contention = 1.0 + (worker.cpu_usage_percent as f64 / 100.0);
        (base_ms / core_factor) * contention
    }

    /// Estimates network transfer time (input + result) in ms.
    /// Returns latency_ms if workload is already cached on the worker.
    pub fn estimate_transfer_ms(&self, job: &JobRequest, worker: &WorkerSnapshot) -> f64 {
        if worker
            .cached_workloads
            .iter()
            .any(|w| w == &job.workload_id)
        {
            return worker.latency_ms;
        }
        let mbps = worker.network_mbps.max(1.0);
        let bytes_per_ms = (mbps * 125_000.0) / 1000.0;
        let input_ms = (job.input_size_bytes as f64) / bytes_per_ms;
        worker.latency_ms + input_ms
    }

    /// Total estimated completion time = queue wait + transfer + compute.
    pub fn estimate_total_ms(&self, job: &JobRequest, worker: &WorkerSnapshot) -> f64 {
        worker.queue_wait_ms
            + self.estimate_transfer_ms(job, worker)
            + self.estimate_compute_ms(job, worker)
    }
}
