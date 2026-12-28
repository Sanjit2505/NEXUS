use crate::estimator::RuntimeEstimator;
use crate::types::{JobRequest, WorkerSnapshot};

fn std_dev(vals: &[f64]) -> f64 {
    if vals.len() < 2 {
        return 0.0;
    }
    let mean = vals.iter().sum::<f64>() / (vals.len() as f64);
    let var = vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (vals.len() as f64);
    var.sqrt()
}

/// Builds the exact 18-feature vector matching `deployment_v4/scaler.json`:
/// [contention_code, worker_profile_code, num_tasks, num_workers, total_cpu_capacity,
///  total_mem_capacity, cpu_capacity_std, network_mbps_std, total_est_duration_s,
///  mean_est_duration_s, max_est_duration_s, total_cpu_demand, mean_cpu_demand,
///  total_mem_demand, dep_ratio, ready_at_start, workload_to_capacity_ratio, arrival_span_s]
pub fn build_runtime_features(
    workers: &[WorkerSnapshot],
    jobs: &[JobRequest],
    estimator: &RuntimeEstimator,
    dep_ratio: f64,
    arrival_span_s: f64,
) -> [f32; 18] {
    let online: Vec<&WorkerSnapshot> = workers
        .iter()
        .filter(|w| w.online && !w.draining && !w.maintenance)
        .collect();
    let num_workers = online.len() as f64;
    let total_cpu_capacity: f64 = online.iter().map(|w| w.free_cpu_cores() as f64).sum();
    let total_mem_capacity = num_workers * 100.0; // 100% per worker matching v4 normalized scale

    let cpu_std = std_dev(
        &online
            .iter()
            .map(|w| w.cpu_cores as f64)
            .collect::<Vec<_>>(),
    );
    let measured_nets: Vec<f64> = online
        .iter()
        .map(|w| w.network_mbps)
        .filter(|&m| m > 0.0 && m.is_finite())
        .collect();
    let net_std = std_dev(&measured_nets);
    let worker_profile_code = if cpu_std > 0.0 || net_std > 0.0 {
        1.0
    } else {
        0.0
    };

    let num_tasks = jobs.len() as f64;
    let total_cpu_demand: f64 = jobs.iter().map(|j| j.cpu_cores_required as f64).sum();
    let mean_cpu_demand = if num_tasks > 0.0 {
        total_cpu_demand / num_tasks
    } else {
        0.0
    };

    let mean_worker_ram_mb = if num_workers > 0.0 {
        online
            .iter()
            .map(|w| w.available_ram_mb as f64)
            .sum::<f64>()
            / num_workers
    } else {
        1.0
    }
    .max(1.0);
    let total_mem_demand: f64 = jobs
        .iter()
        .map(|j| (j.ram_mb_required as f64 / mean_worker_ram_mb) * 100.0)
        .sum();

    let mut est_durs = Vec::with_capacity(jobs.len());
    if let Some(ref_w) = online.first() {
        for j in jobs {
            est_durs.push(estimator.estimate_compute_ms(j, ref_w) / 1000.0);
        }
    }
    let total_est_dur: f64 = est_durs.iter().sum();
    let mean_est_dur = if !est_durs.is_empty() {
        total_est_dur / (est_durs.len() as f64)
    } else {
        0.0
    };
    let max_est_dur = est_durs.iter().cloned().fold(0.0_f64, f64::max);

    let ratio = if total_cpu_capacity > 0.0 {
        total_cpu_demand / total_cpu_capacity
    } else {
        0.0
    };
    let contention_code = if ratio >= 4.0 {
        3.0
    } else if ratio >= 2.0 {
        2.0
    } else if ratio >= 1.0 {
        1.0
    } else {
        0.0
    };

    [
        contention_code as f32,
        worker_profile_code as f32,
        num_tasks as f32,
        num_workers as f32,
        total_cpu_capacity as f32,
        total_mem_capacity as f32,
        cpu_std as f32,
        net_std as f32,
        total_est_dur as f32,
        mean_est_dur as f32,
        max_est_dur as f32,
        total_cpu_demand as f32,
        mean_cpu_demand as f32,
        total_mem_demand as f32,
        dep_ratio as f32,
        num_tasks as f32, // ready_at_start
        ratio as f32,
        arrival_span_s as f32,
    ]
}
