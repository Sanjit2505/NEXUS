use std::collections::HashMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::cluster::SimulatedMachine;
use crate::engine::{run_simulation, SimulationMetrics};
use crate::workload::SimTask;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ContentionLevel {
    Low,
    Medium,
    High,
    Extreme,
}

impl ContentionLevel {
    pub fn arrival_scale(&self) -> f64 {
        match self {
            ContentionLevel::Low => 1.0,
            ContentionLevel::Medium => 0.25,
            ContentionLevel::High => 0.05,
            ContentionLevel::Extreme => 0.001,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum WorkerProfile {
    Homogeneous,
    Heterogeneous,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioConfig {
    pub scenario_id: String,
    pub seed: u64,
    pub task_offset: usize,
    pub tasks_limit: usize,
    pub machines_limit: usize,
    pub contention: ContentionLevel,
    pub worker_profile: WorkerProfile,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreSchedulingFeatures {
    pub num_tasks: usize,
    pub num_workers: usize,
    pub total_cpu_capacity: u32,
    pub total_mem_capacity: u64,
    pub cpu_capacity_std: f64,
    pub network_mbps_std: f64,
    pub total_est_duration_s: f64,
    pub mean_est_duration_s: f64,
    pub max_est_duration_s: f64,
    pub total_cpu_demand: u32,
    pub mean_cpu_demand: f64,
    pub total_mem_demand: u64,
    pub dep_ratio: f64,
    pub ready_at_start: usize,
    pub workload_to_capacity_ratio: f64,
    pub arrival_span_s: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioResult {
    pub config: ScenarioConfig,
    pub pre_scheduling_features: PreSchedulingFeatures,
    pub winning_algorithm: String,
    pub is_tie: bool,
    pub winner_margin: f64,
    pub scores: HashMap<String, f64>,
    pub metrics: Vec<SimulationMetrics>,
}

pub fn prepare_scenario_inputs(
    config: &ScenarioConfig,
    base_machines: &[SimulatedMachine],
    base_tasks: &[SimTask],
) -> (Vec<SimulatedMachine>, Vec<SimTask>) {
    let machines: Vec<SimulatedMachine> = base_machines
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let mut m2 = m.clone();
            if config.worker_profile == WorkerProfile::Heterogeneous {
                let factor = ((i as u64 + config.seed) % 3) as u32 + 1;
                m2.cpu_cores = (m.cpu_cores / factor).max(2);
                m2.network_mbps = match factor {
                    1 => 1000.0,
                    2 => 250.0,
                    _ => 50.0,
                };
                m2.latency_ms = (factor as f64) * 5.0;
            }
            m2
        })
        .collect();

    let min_arr = base_tasks
        .iter()
        .map(|t| t.arrival_time_s)
        .min()
        .unwrap_or(0);
    let scale = config.contention.arrival_scale();
    let tasks: Vec<SimTask> = base_tasks
        .iter()
        .map(|t| {
            let mut t2 = t.clone();
            t2.arrival_time_s = min_arr + (((t.arrival_time_s - min_arr) as f64) * scale) as i64;
            t2
        })
        .collect();

    (machines, tasks)
}

pub fn evaluate_scenario(
    config: ScenarioConfig,
    base_machines: &[SimulatedMachine],
    base_tasks: &[SimTask],
) -> Result<ScenarioResult, String> {
    let (machines, tasks) = prepare_scenario_inputs(&config, base_machines, base_tasks);
    let algos = ["fcfs", "round-robin", "min-min", "max-min", "heft"];
    let mut metrics = Vec::with_capacity(algos.len());

    for algo in algos {
        let outcome = run_simulation(algo, &machines, &tasks)?;
        metrics.push(outcome.metrics);
    }

    // Objective Formulation B:
    // J = 0.5 * normalized_makespan + 0.3 * normalized_avg_completion + 0.2 * normalized_avg_wait
    let norm = |vals: Vec<f64>| -> Vec<f64> {
        let mn = vals.iter().cloned().fold(f64::INFINITY, f64::min);
        let mx = vals.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
        let span = mx - mn;
        if span.abs() < f64::EPSILON {
            vec![0.0; vals.len()]
        } else {
            vals.into_iter().map(|v| (v - mn) / span).collect()
        }
    };

    let n_ms = norm(metrics.iter().map(|m| m.makespan_s as f64).collect());
    let n_cs = norm(metrics.iter().map(|m| m.avg_completion_s).collect());
    let n_ws = norm(metrics.iter().map(|m| m.avg_wait_s).collect());

    let mut scores = HashMap::new();
    let mut ranked: Vec<(String, f64)> = Vec::new();
    for (i, m) in metrics.iter().enumerate() {
        let j = 0.5 * n_ms[i] + 0.3 * n_cs[i] + 0.2 * n_ws[i];
        scores.insert(m.algorithm.clone(), j);
        ranked.push((m.algorithm.clone(), j));
    }

    ranked.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    let winning_algorithm = ranked[0].0.clone();
    let margin = if ranked.len() > 1 {
        (ranked[1].1 - ranked[0].1).abs()
    } else {
        0.0
    };
    let is_tie = margin < 1e-6;

    let pre_scheduling_features = compute_pre_scheduling_features(&machines, &tasks);

    Ok(ScenarioResult {
        config,
        pre_scheduling_features,
        winning_algorithm,
        is_tie,
        winner_margin: margin,
        scores,
        metrics,
    })
}

fn std_dev(vals: &[f64]) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let mean = vals.iter().sum::<f64>() / (vals.len() as f64);
    let var = vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / (vals.len() as f64);
    var.sqrt()
}

pub fn compute_pre_scheduling_features(
    machines: &[SimulatedMachine],
    tasks: &[SimTask],
) -> PreSchedulingFeatures {
    let num_workers = machines.len();
    let total_cpu_capacity: u32 = machines.iter().map(|m| m.cpu_cores).sum();
    let total_mem_capacity: u64 = machines.iter().map(|m| m.mem_normalized).sum();
    let cpu_capacity_std = std_dev(
        &machines
            .iter()
            .map(|m| m.cpu_cores as f64)
            .collect::<Vec<_>>(),
    );
    let network_mbps_std = std_dev(&machines.iter().map(|m| m.network_mbps).collect::<Vec<_>>());

    let num_tasks = tasks.len();
    let total_est_duration_s: f64 = tasks.iter().map(|t| t.duration_s as f64).sum();
    let mean_est_duration_s = if num_tasks > 0 {
        total_est_duration_s / (num_tasks as f64)
    } else {
        0.0
    };
    let max_est_duration_s = tasks
        .iter()
        .map(|t| t.duration_s as f64)
        .fold(0.0_f64, f64::max);
    let total_cpu_demand: u32 = tasks.iter().map(|t| t.cpu_cores_required).sum();
    let mean_cpu_demand = if num_tasks > 0 {
        total_cpu_demand as f64 / (num_tasks as f64)
    } else {
        0.0
    };
    let total_mem_demand: u64 = tasks.iter().map(|t| t.mem_normalized_required).sum();
    let dep_count = tasks.iter().filter(|t| !t.is_independent).count();
    let dep_ratio = if num_tasks > 0 {
        dep_count as f64 / (num_tasks as f64)
    } else {
        0.0
    };
    let min_arr = tasks.iter().map(|t| t.arrival_time_s).min().unwrap_or(0);
    let max_arr = tasks.iter().map(|t| t.arrival_time_s).max().unwrap_or(0);
    let ready_at_start = tasks
        .iter()
        .filter(|t| t.is_independent && t.arrival_time_s == min_arr)
        .count();
    let workload_to_capacity_ratio = if total_cpu_capacity > 0 {
        total_cpu_demand as f64 / (total_cpu_capacity as f64)
    } else {
        0.0
    };

    PreSchedulingFeatures {
        num_tasks,
        num_workers,
        total_cpu_capacity,
        total_mem_capacity,
        cpu_capacity_std,
        network_mbps_std,
        total_est_duration_s,
        mean_est_duration_s,
        max_est_duration_s,
        total_cpu_demand,
        mean_cpu_demand,
        total_mem_demand,
        dep_ratio,
        ready_at_start,
        workload_to_capacity_ratio,
        arrival_span_s: (max_arr - min_arr).max(0),
    }
}

pub fn save_master_manifest(out_dir: &Path, results: &[ScenarioResult]) -> Result<(), String> {
    std::fs::create_dir_all(out_dir).map_err(|e| e.to_string())?;
    let json = serde_json::to_string_pretty(results).map_err(|e| e.to_string())?;
    std::fs::write(out_dir.join("master_scenario_manifest.json"), json)
        .map_err(|e| e.to_string())?;
    Ok(())
}
