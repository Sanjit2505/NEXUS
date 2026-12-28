use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use nexus_proto::v1::{Heartbeat, WorkerRegistration, WorkerStatus};
use serde::Serialize;
use tokio::sync::RwLock;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum ConnectionStatus {
    Online,
    Offline,
    Draining,
    Maintenance,
}

impl std::fmt::Display for ConnectionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectionStatus::Online => write!(f, "ONLINE"),
            ConnectionStatus::Offline => write!(f, "OFFLINE"),
            ConnectionStatus::Draining => write!(f, "DRAINING"),
            ConnectionStatus::Maintenance => write!(f, "MAINTENANCE"),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ResourceSnapshot {
    pub timestamp_utc: DateTime<Utc>,
    pub cpu_usage_percent: f32,
    pub available_memory_mb: u64,
    pub disk_free_mb: u64,
    pub active_jobs: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct ClusterSummary {
    pub total_workers: usize,
    pub online_workers: usize,
    pub offline_workers: usize,
    pub draining_workers: usize,
    pub maintenance_workers: usize,
    pub total_cpu_cores: u32,
    pub available_cpu_cores: u32,
    pub total_ram_mb: u64,
    pub available_ram_mb: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkerRecord {
    pub worker_id: String,
    pub hostname: String,
    pub os_name: String,
    pub os_version: String,
    pub cpu_brand: String,
    pub cpu_cores: u32,
    pub total_memory_mb: u64,
    pub available_memory_mb: u64,
    pub cpu_usage_percent: f32,
    pub reserved_cpu_cores: u32,
    pub reserved_ram_mb: u64,
    pub architecture: String,
    pub docker_available: bool,
    pub agent_version: String,
    pub network_address: String,
    pub supported_runtimes: Vec<String>,
    pub disk_free_mb: u64,
    pub active_jobs: u32,
    pub active_containers: u32,
    pub measured_network_mbps: Option<f64>,
    #[serde(skip)]
    pub network_measured_at: Option<Instant>,
    pub status: ConnectionStatus,
    pub registered_at: DateTime<Utc>,
    pub last_heartbeat_utc: DateTime<Utc>,
    #[serde(skip)]
    pub last_heartbeat: Instant,
    #[serde(skip)]
    pub resource_history: VecDeque<ResourceSnapshot>,
}

#[derive(Debug, Clone)]
pub struct WorkerRegistry {
    workers: Arc<RwLock<HashMap<String, WorkerRecord>>>,
    heartbeat_interval_secs: u64,
}

impl WorkerRegistry {
    pub fn new(heartbeat_interval_secs: u64) -> Self {
        Self {
            workers: Arc::new(RwLock::new(HashMap::new())),
            heartbeat_interval_secs,
        }
    }

    pub fn heartbeat_interval_secs(&self) -> u64 {
        self.heartbeat_interval_secs
    }

    /// Validates incoming worker registration data.
    pub fn validate_registration(req: &WorkerRegistration) -> Result<(), String> {
        if req.worker_id.trim().is_empty() {
            return Err("worker_id must not be empty".to_string());
        }
        if req.worker_id.len() > 128 {
            return Err("worker_id exceeds maximum length of 128 characters".to_string());
        }
        if req.hostname.trim().is_empty() {
            return Err("hostname must not be empty".to_string());
        }
        if req.os_name.trim().is_empty() {
            return Err("os_name must not be empty".to_string());
        }
        if req.cpu_cores == 0 {
            return Err("cpu_cores must be greater than 0".to_string());
        }
        if req.total_memory_mb == 0 {
            return Err("total_memory_mb must be greater than 0".to_string());
        }
        Ok(())
    }

    /// Registers a worker. Rejects duplicate active (Online) registrations.
    /// Allows re-registration if the worker was previously marked Offline.
    pub async fn register(&self, req: WorkerRegistration) -> Result<String, String> {
        Self::validate_registration(&req)?;

        let mut workers = self.workers.write().await;
        if let Some(existing) = workers.get(&req.worker_id) {
            if existing.status == ConnectionStatus::Online {
                return Err(format!(
                    "Duplicate registration rejected: worker '{}' is already ONLINE",
                    req.worker_id
                ));
            }
        }

        let now_utc = Utc::now();
        let now_instant = Instant::now();
        let worker_id = req.worker_id.clone();

        let record = WorkerRecord {
            worker_id: req.worker_id,
            hostname: req.hostname,
            os_name: req.os_name,
            os_version: req.os_version,
            cpu_brand: req.cpu_brand,
            cpu_cores: req.cpu_cores,
            total_memory_mb: req.total_memory_mb,
            available_memory_mb: req.available_memory_mb,
            cpu_usage_percent: 0.0,
            reserved_cpu_cores: 0,
            reserved_ram_mb: 0,
            architecture: req.architecture,
            docker_available: req.docker_available,
            agent_version: req.agent_version,
            network_address: req.network_address,
            supported_runtimes: req.supported_runtimes,
            disk_free_mb: 0,
            active_jobs: 0,
            active_containers: 0,
            measured_network_mbps: None,
            network_measured_at: None,
            status: ConnectionStatus::Online,
            registered_at: now_utc,
            last_heartbeat_utc: now_utc,
            last_heartbeat: now_instant,
            resource_history: VecDeque::with_capacity(60),
        };

        workers.insert(worker_id.clone(), record);
        Ok(format!("Worker '{}' registered successfully", worker_id))
    }

    /// Updates worker state from an incoming heartbeat.
    pub async fn record_heartbeat(&self, hb: Heartbeat) -> Result<String, String> {
        if hb.worker_id.trim().is_empty() {
            return Err("worker_id must not be empty".to_string());
        }

        let mut workers = self.workers.write().await;
        let Some(record) = workers.get_mut(&hb.worker_id) else {
            return Err(format!(
                "Worker '{}' is not registered; registration required",
                hb.worker_id
            ));
        };

        record.last_heartbeat = Instant::now();
        record.last_heartbeat_utc = Utc::now();
        record.available_memory_mb = hb.available_memory_mb;
        record.cpu_usage_percent = hb.cpu_usage_percent;
        record.disk_free_mb = hb.disk_free_mb;
        record.active_jobs = hb.active_jobs;
        record.active_containers = hb.active_containers;
        if hb.network_mbps > 0.0 {
            record.measured_network_mbps = Some(hb.network_mbps);
            record.network_measured_at = Some(Instant::now());
        }

        if record.resource_history.len() >= 60 {
            record.resource_history.pop_front();
        }
        record.resource_history.push_back(ResourceSnapshot {
            timestamp_utc: record.last_heartbeat_utc,
            cpu_usage_percent: hb.cpu_usage_percent,
            available_memory_mb: hb.available_memory_mb,
            disk_free_mb: hb.disk_free_mb,
            active_jobs: hb.active_jobs,
        });

        if record.status == ConnectionStatus::Offline {
            record.status = match WorkerStatus::try_from(hb.status) {
                Ok(WorkerStatus::Offline) => ConnectionStatus::Offline,
                _ => ConnectionStatus::Online,
            };
        }

        Ok(format!("Heartbeat acknowledged for '{}'", hb.worker_id))
    }

    /// Marks workers as Offline if they haven't sent a heartbeat within `timeout`.
    /// Returns the list of worker IDs that transitioned from Online to Offline.
    pub async fn check_timeouts(&self, timeout: Duration) -> Vec<String> {
        let mut workers = self.workers.write().await;
        let mut timed_out = Vec::new();
        let now = Instant::now();

        for (id, record) in workers.iter_mut() {
            if record.status == ConnectionStatus::Online
                && now.duration_since(record.last_heartbeat) > timeout
            {
                record.status = ConnectionStatus::Offline;
                timed_out.push(id.clone());
            }
        }

        timed_out
    }

    /// Returns a snapshot of all registered workers sorted by worker_id.
    pub async fn list_workers(&self) -> Vec<WorkerRecord> {
        let workers = self.workers.read().await;
        let mut list: Vec<WorkerRecord> = workers.values().cloned().collect();
        list.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        list
    }

    pub async fn get_worker(&self, worker_id: &str) -> Option<WorkerRecord> {
        let workers = self.workers.read().await;
        workers.get(worker_id).cloned()
    }

    /// Atomically reserves CPU and RAM on an ONLINE worker.
    pub async fn reserve_resources(
        &self,
        worker_id: &str,
        cpu: u32,
        ram_mb: u64,
    ) -> Result<(), String> {
        let mut workers = self.workers.write().await;
        let w = workers
            .get_mut(worker_id)
            .ok_or_else(|| format!("Worker '{}' not found", worker_id))?;

        if w.status != ConnectionStatus::Online {
            return Err(format!(
                "Worker '{}' is {} (not ONLINE)",
                worker_id, w.status
            ));
        }
        let free_cpu = w.cpu_cores.saturating_sub(w.reserved_cpu_cores);
        let free_ram = w.available_memory_mb.saturating_sub(w.reserved_ram_mb);
        if free_cpu < cpu {
            return Err(format!(
                "Worker '{}' insufficient CPU: need {}, free {}",
                worker_id, cpu, free_cpu
            ));
        }
        if free_ram < ram_mb {
            return Err(format!(
                "Worker '{}' insufficient RAM: need {} MB, free {} MB",
                worker_id, ram_mb, free_ram
            ));
        }
        w.reserved_cpu_cores += cpu;
        w.reserved_ram_mb += ram_mb;
        Ok(())
    }

    /// Releases reserved CPU and RAM on a worker.
    pub async fn release_resources(&self, worker_id: &str, cpu: u32, ram_mb: u64) {
        let mut workers = self.workers.write().await;
        if let Some(w) = workers.get_mut(worker_id) {
            w.reserved_cpu_cores = w.reserved_cpu_cores.saturating_sub(cpu);
            w.reserved_ram_mb = w.reserved_ram_mb.saturating_sub(ram_mb);
        }
    }

    pub async fn record_network_throughput(&self, worker_id: &str, mbps: f64) {
        if mbps <= 0.0 || !mbps.is_finite() {
            return;
        }
        let mut workers = self.workers.write().await;
        if let Some(w) = workers.get_mut(worker_id) {
            w.measured_network_mbps = Some(mbps);
            w.network_measured_at = Some(Instant::now());
        }
    }

    pub async fn set_worker_status(
        &self,
        worker_id: &str,
        status: ConnectionStatus,
    ) -> Result<(), String> {
        let mut workers = self.workers.write().await;
        let w = workers
            .get_mut(worker_id)
            .ok_or_else(|| format!("Worker '{}' not found", worker_id))?;
        w.status = status;
        Ok(())
    }

    pub async fn remove_worker(&self, worker_id: &str) -> Result<(), String> {
        let mut workers = self.workers.write().await;
        workers
            .remove(worker_id)
            .map(|_| ())
            .ok_or_else(|| format!("Worker '{}' not found", worker_id))
    }

    pub async fn cluster_summary(&self) -> ClusterSummary {
        let workers = self.workers.read().await;
        let mut summary = ClusterSummary {
            total_workers: workers.len(),
            online_workers: 0,
            offline_workers: 0,
            draining_workers: 0,
            maintenance_workers: 0,
            total_cpu_cores: 0,
            available_cpu_cores: 0,
            total_ram_mb: 0,
            available_ram_mb: 0,
        };
        for w in workers.values() {
            match w.status {
                ConnectionStatus::Online => {
                    summary.online_workers += 1;
                    summary.available_cpu_cores += w.cpu_cores.saturating_sub(w.reserved_cpu_cores);
                    summary.available_ram_mb +=
                        w.available_memory_mb.saturating_sub(w.reserved_ram_mb);
                }
                ConnectionStatus::Offline => summary.offline_workers += 1,
                ConnectionStatus::Draining => summary.draining_workers += 1,
                ConnectionStatus::Maintenance => summary.maintenance_workers += 1,
            }
            summary.total_cpu_cores += w.cpu_cores;
            summary.total_ram_mb += w.total_memory_mb;
        }
        summary
    }
}
