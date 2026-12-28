use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::algorithms::create_scheduler;
use crate::types::{JobRequest, WorkerSnapshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkMetrics {
    pub algorithm: String,
    pub jobs_scheduled: usize,
    pub makespan_ms: f64,
    pub avg_completion_ms: f64,
    pub scheduling_overhead_us: u128,
}

pub fn run_benchmark_suite(
    jobs: &[JobRequest],
    workers: &[WorkerSnapshot],
) -> Vec<BenchmarkMetrics> {
    let algos = ["fcfs", "round-robin", "min-min", "max-min", "heft"];
    let mut results = Vec::new();

    for algo in algos {
        let scheduler = create_scheduler(algo).unwrap();
        let mut sim_workers = workers.to_vec();
        let mut total_completion = 0.0;
        let mut makespan = 0.0_f64;
        let mut scheduled = 0;

        let start = Instant::now();
        for job in jobs {
            if let Ok(sel) = scheduler.select_worker(job, &sim_workers) {
                scheduled += 1;
                total_completion += sel.estimated_completion_ms;
                makespan = makespan.max(sel.estimated_completion_ms);
                if let Some(w) = sim_workers
                    .iter_mut()
                    .find(|w| w.worker_id == sel.selected_worker_id)
                {
                    w.queue_wait_ms += sel.estimated_compute_ms;
                }
            }
        }
        let overhead_us = start.elapsed().as_micros();

        results.push(BenchmarkMetrics {
            algorithm: algo.to_string(),
            jobs_scheduled: scheduled,
            makespan_ms: makespan,
            avg_completion_ms: if scheduled > 0 {
                total_completion / (scheduled as f64)
            } else {
                0.0
            },
            scheduling_overhead_us: overhead_us,
        });
    }

    results
}

pub fn to_csv(metrics: &[BenchmarkMetrics]) -> String {
    let mut out = String::from(
        "algorithm,jobs_scheduled,makespan_ms,avg_completion_ms,scheduling_overhead_us\n",
    );
    for m in metrics {
        out.push_str(&format!(
            "{},{},{:.2},{:.2},{}\n",
            m.algorithm,
            m.jobs_scheduled,
            m.makespan_ms,
            m.avg_completion_ms,
            m.scheduling_overhead_us
        ));
    }
    out
}

pub fn to_json(metrics: &[BenchmarkMetrics]) -> Result<String, String> {
    serde_json::to_string_pretty(metrics).map_err(|e| e.to_string())
}
