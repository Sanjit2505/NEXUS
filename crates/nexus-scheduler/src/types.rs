use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRequest {
    pub job_id: String,
    pub workload_id: String,
    pub priority: u32,
    pub cpu_cores_required: u32,
    pub ram_mb_required: u64,
    pub gpu_required: bool,
    pub required_os: Option<String>,
    pub required_arch: Option<String>,
    pub required_runtime: Option<String>,
    pub input_size_bytes: u64,
    pub deadline_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSnapshot {
    pub worker_id: String,
    pub online: bool,
    pub draining: bool,
    pub maintenance: bool,
    pub os_name: String,
    pub architecture: String,
    pub docker_available: bool,
    pub supported_runtimes: Vec<String>,
    pub cpu_cores: u32,
    pub reserved_cpu_cores: u32,
    pub available_ram_mb: u64,
    pub reserved_ram_mb: u64,
    pub cpu_usage_percent: f32,
    pub has_gpu: bool,
    pub network_mbps: f64,
    pub latency_ms: f64,
    pub queue_wait_ms: f64,
    pub cached_workloads: Vec<String>,
}

impl WorkerSnapshot {
    pub fn free_cpu_cores(&self) -> u32 {
        self.cpu_cores.saturating_sub(self.reserved_cpu_cores)
    }

    pub fn free_ram_mb(&self) -> u64 {
        self.available_ram_mb.saturating_sub(self.reserved_ram_mb)
    }
}

#[derive(Debug, Clone)]
pub struct EligibilityResult {
    pub eligible: Vec<WorkerSnapshot>,
    pub rejected: Vec<(String, String)>,
}

pub fn filter_eligible_workers(job: &JobRequest, workers: &[WorkerSnapshot]) -> EligibilityResult {
    let mut eligible = Vec::new();
    let mut rejected = Vec::new();

    for w in workers {
        if !w.online {
            rejected.push((w.worker_id.clone(), "Worker is OFFLINE".to_string()));
            continue;
        }
        if w.draining {
            rejected.push((w.worker_id.clone(), "Worker is DRAINING".to_string()));
            continue;
        }
        if w.maintenance {
            rejected.push((w.worker_id.clone(), "Worker is in MAINTENANCE".to_string()));
            continue;
        }
        if w.free_cpu_cores() < job.cpu_cores_required {
            rejected.push((
                w.worker_id.clone(),
                format!(
                    "Insufficient CPU: need {}, free {}",
                    job.cpu_cores_required,
                    w.free_cpu_cores()
                ),
            ));
            continue;
        }
        if w.free_ram_mb() < job.ram_mb_required {
            rejected.push((
                w.worker_id.clone(),
                format!(
                    "Insufficient RAM: need {} MB, free {} MB",
                    job.ram_mb_required,
                    w.free_ram_mb()
                ),
            ));
            continue;
        }
        if job.gpu_required && !w.has_gpu {
            rejected.push((
                w.worker_id.clone(),
                "GPU required but unavailable".to_string(),
            ));
            continue;
        }
        if let Some(ref req_os) = job.required_os {
            if !w.os_name.eq_ignore_ascii_case(req_os) {
                rejected.push((
                    w.worker_id.clone(),
                    format!("OS mismatch: need {}, got {}", req_os, w.os_name),
                ));
                continue;
            }
        }
        if let Some(ref req_arch) = job.required_arch {
            if !w.architecture.eq_ignore_ascii_case(req_arch) {
                rejected.push((
                    w.worker_id.clone(),
                    format!("Arch mismatch: need {}, got {}", req_arch, w.architecture),
                ));
                continue;
            }
        }
        if let Some(ref req_rt) = job.required_runtime {
            if req_rt.eq_ignore_ascii_case("docker") && !w.docker_available {
                rejected.push((
                    w.worker_id.clone(),
                    "Docker runtime unavailable".to_string(),
                ));
                continue;
            }
            if !w
                .supported_runtimes
                .iter()
                .any(|r| r.eq_ignore_ascii_case(req_rt))
            {
                rejected.push((
                    w.worker_id.clone(),
                    format!("Runtime '{}' not supported", req_rt),
                ));
                continue;
            }
        }
        eligible.push(w.clone());
    }

    EligibilityResult { eligible, rejected }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSelection {
    pub job_id: String,
    pub selected_worker_id: String,
    pub algorithm: String,
    pub eligible_workers: Vec<String>,
    pub rejected_workers: Vec<(String, String)>,
    pub estimated_compute_ms: f64,
    pub estimated_transfer_ms: f64,
    pub estimated_completion_ms: f64,
    pub timestamp_utc: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulingError {
    NoEligibleWorkers(String),
    InvalidConfiguration(String),
}

impl std::fmt::Display for SchedulingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchedulingError::NoEligibleWorkers(msg) => write!(f, "No eligible workers: {}", msg),
            SchedulingError::InvalidConfiguration(msg) => {
                write!(f, "Invalid scheduler config: {}", msg)
            }
        }
    }
}

impl std::error::Error for SchedulingError {}
