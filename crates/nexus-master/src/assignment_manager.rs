use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus_proto::v1::master_job_directive::Directive;
use nexus_proto::v1::{
    JobAcknowledgement, JobAssignment, JobOffer, JobOfferResponse, MasterJobDirective,
};
use nexus_scheduler::algorithms::create_scheduler;
use nexus_scheduler::types::{JobRequest, WorkerSnapshot};
use tokio::sync::{mpsc, RwLock};
use tonic::Status;
use uuid::Uuid;

use crate::job::{Job, JobStatus};
use crate::job_manager::JobManager;
use crate::registry::{ConnectionStatus, WorkerRecord, WorkerRegistry};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignmentState {
    OfferPending,
    Assigned,
    Acknowledged,
}

#[derive(Debug, Clone)]
pub struct AssignmentRecord {
    pub assignment_id: String,
    pub job_id: String,
    pub worker_id: String,
    pub cpu_cores: u32,
    pub ram_mb: u64,
    pub state: AssignmentState,
    pub expires_at: Instant,
}

#[derive(Debug, Default)]
struct AssignmentStore {
    /// Keyed by job_id to guarantee one job is never assigned to two workers simultaneously.
    active_by_job: HashMap<String, AssignmentRecord>,
    /// Outbound directive streams for connected workers.
    worker_streams: HashMap<String, mpsc::Sender<Result<MasterJobDirective, Status>>>,
}

#[derive(Debug, Clone, Default)]
pub struct AssignmentManager {
    store: Arc<RwLock<AssignmentStore>>,
}

impl AssignmentManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a worker's outbound directive stream.
    pub async fn register_worker_stream(
        &self,
        worker_id: String,
        tx: mpsc::Sender<Result<MasterJobDirective, Status>>,
    ) {
        let mut store = self.store.write().await;
        store.worker_streams.insert(worker_id, tx);
    }

    /// Removes a worker's outbound directive stream.
    pub async fn unregister_worker_stream(&self, worker_id: &str) {
        let mut store = self.store.write().await;
        store.worker_streams.remove(worker_id);
    }

    /// Checks whether a worker is eligible for a job (ONLINE + sufficient unreserved CPU & RAM).
    pub fn is_worker_eligible(worker: &WorkerRecord, job: &Job) -> bool {
        let free_cpu = worker.cpu_cores.saturating_sub(worker.reserved_cpu_cores);
        let free_ram = worker
            .available_memory_mb
            .saturating_sub(worker.reserved_ram_mb);
        worker.status == ConnectionStatus::Online
            && free_cpu >= job.cpu_cores_required
            && free_ram >= job.ram_mb_required
    }

    fn to_worker_snapshot(w: &WorkerRecord) -> WorkerSnapshot {
        WorkerSnapshot {
            worker_id: w.worker_id.clone(),
            online: w.status == ConnectionStatus::Online,
            draining: w.status == ConnectionStatus::Draining,
            maintenance: w.status == ConnectionStatus::Maintenance,
            os_name: w.os_name.clone(),
            architecture: w.architecture.clone(),
            docker_available: true,
            supported_runtimes: vec!["docker".to_string(), "native".to_string()],
            cpu_cores: w.cpu_cores,
            reserved_cpu_cores: w.reserved_cpu_cores,
            available_ram_mb: w.available_memory_mb,
            reserved_ram_mb: w.reserved_ram_mb,
            cpu_usage_percent: w.cpu_usage_percent,
            has_gpu: false,
            network_mbps: w.measured_network_mbps.unwrap_or(100.0),
            latency_ms: 1.0,
            queue_wait_ms: 0.0,
            cached_workloads: Vec::new(),
        }
    }

    fn to_job_request(job: &Job) -> JobRequest {
        JobRequest {
            job_id: job.job_id.clone(),
            workload_id: job.workload_id.clone(),
            priority: job.priority.max(0) as u32,
            cpu_cores_required: job.cpu_cores_required,
            ram_mb_required: job.ram_mb_required,
            gpu_required: false,
            required_os: None,
            required_arch: None,
            required_runtime: None,
            input_size_bytes: 0,
            deadline_ms: None,
        }
    }

    /// Attempts to reserve and offer a specific queued job to an eligible ONLINE worker
    /// using the default FCFS scheduler.
    pub async fn offer_job_to_eligible_worker(
        &self,
        job: &Job,
        registry: &WorkerRegistry,
        job_manager: &JobManager,
        offer_timeout: Duration,
    ) -> Result<Option<String>, String> {
        self.offer_job_with_scheduler(job, registry, job_manager, offer_timeout, "fcfs")
            .await
    }

    /// Attempts to reserve and offer a specific queued job to an eligible ONLINE worker
    /// selected by `scheduler_name` (falls back to `fcfs` if unknown).
    pub async fn offer_job_with_scheduler(
        &self,
        job: &Job,
        registry: &WorkerRegistry,
        job_manager: &JobManager,
        offer_timeout: Duration,
        scheduler_name: &str,
    ) -> Result<Option<String>, String> {
        {
            let store = self.store.read().await;
            if store.active_by_job.contains_key(&job.job_id) {
                return Err(format!(
                    "Duplicate assignment prevented: job '{}' already has an active reservation",
                    job.job_id
                ));
            }
        }

        let workers = registry.list_workers().await;
        let snapshots: Vec<WorkerSnapshot> = workers.iter().map(Self::to_worker_snapshot).collect();
        let job_req = Self::to_job_request(job);

        let scheduler = create_scheduler(scheduler_name)
            .or_else(|_| create_scheduler("fcfs"))
            .map_err(|e| format!("Failed to create scheduler: {}", e))?;

        let selected_worker_id = match scheduler.select_worker(&job_req, &snapshots) {
            Ok(selection) => selection.selected_worker_id,
            Err(_) => {
                // No eligible worker right now; requeue so it stays QUEUED.
                let _ = job_manager.requeue_job(&job.job_id).await;
                return Ok(None);
            }
        };

        let Some(worker) = workers
            .into_iter()
            .find(|w| w.worker_id == selected_worker_id && Self::is_worker_eligible(w, job))
        else {
            let _ = job_manager.requeue_job(&job.job_id).await;
            return Ok(None);
        };

        if let Err(e) = registry
            .reserve_resources(
                &worker.worker_id,
                job.cpu_cores_required,
                job.ram_mb_required,
            )
            .await
        {
            let _ = job_manager.requeue_job(&job.job_id).await;
            return Err(e);
        }

        let assignment_id = format!("assign-{}", &Uuid::new_v4().to_string()[..8]);

        // Transition job QUEUED -> OFFERED
        if let Err(e) = job_manager
            .transition_status(&job.job_id, JobStatus::Offered)
            .await
        {
            registry
                .release_resources(
                    &worker.worker_id,
                    job.cpu_cores_required,
                    job.ram_mb_required,
                )
                .await;
            return Err(e);
        }

        let record = AssignmentRecord {
            assignment_id: assignment_id.clone(),
            job_id: job.job_id.clone(),
            worker_id: worker.worker_id.clone(),
            cpu_cores: job.cpu_cores_required,
            ram_mb: job.ram_mb_required,
            state: AssignmentState::OfferPending,
            expires_at: Instant::now() + offer_timeout,
        };

        let tx_opt = {
            let mut store = self.store.write().await;
            if store.active_by_job.contains_key(&job.job_id) {
                let _ = job_manager.requeue_job(&job.job_id).await;
                return Err(format!(
                    "Duplicate assignment prevented for job '{}'",
                    job.job_id
                ));
            }
            store.active_by_job.insert(job.job_id.clone(), record);
            store.worker_streams.get(&worker.worker_id).cloned()
        };

        // If a stream is connected, push the JobOffer; otherwise it remains reserved until timeout/response.
        if let Some(tx) = tx_opt {
            let offer = JobOffer {
                assignment_id: assignment_id.clone(),
                job_id: job.job_id.clone(),
                workload_id: job.workload_id.clone(),
                job_name: job.job_name.clone(),
                priority: job.priority,
                cpu_cores_required: job.cpu_cores_required,
                ram_mb_required: job.ram_mb_required,
                worker_id: worker.worker_id.clone(),
            };
            let directive = MasterJobDirective {
                directive: Some(Directive::Offer(offer)),
            };
            if tx.send(Ok(directive)).await.is_err() {
                // Stream closed; release reservation and requeue
                let mut store = self.store.write().await;
                store.active_by_job.remove(&job.job_id);
                drop(store);
                registry
                    .release_resources(
                        &worker.worker_id,
                        job.cpu_cores_required,
                        job.ram_mb_required,
                    )
                    .await;
                let _ = job_manager.requeue_job(&job.job_id).await;
                return Err(format!(
                    "Failed to send offer to worker '{}': stream closed",
                    worker.worker_id
                ));
            }
        }

        Ok(Some(assignment_id))
    }

    /// Releases reserved resources for a completed/failed job idempotently.
    /// Removes the active reservation so duplicate calls cannot double-release.
    pub async fn release_job_resources(&self, job_id: &str, registry: &WorkerRegistry) {
        let removed = {
            let mut store = self.store.write().await;
            store.active_by_job.remove(job_id)
        };
        if let Some(rec) = removed {
            registry
                .release_resources(&rec.worker_id, rec.cpu_cores, rec.ram_mb)
                .await;
        }
    }

    /// Processes a worker's JobOfferResponse.
    pub async fn handle_offer_response(
        &self,
        resp: JobOfferResponse,
        job_manager: &JobManager,
        ack_timeout: Duration,
    ) -> Result<String, String> {
        self.handle_offer_response_with_registry(resp, job_manager, None, ack_timeout)
            .await
    }

    /// Processes a worker's JobOfferResponse and releases reserved resources on rejection/failure.
    pub async fn handle_offer_response_with_registry(
        &self,
        resp: JobOfferResponse,
        job_manager: &JobManager,
        registry: Option<&WorkerRegistry>,
        ack_timeout: Duration,
    ) -> Result<String, String> {
        let mut store = self.store.write().await;
        let Some(record) = store.active_by_job.get_mut(&resp.job_id) else {
            return Err(format!(
                "No active offer reservation found for job '{}'",
                resp.job_id
            ));
        };

        if record.assignment_id != resp.assignment_id || record.worker_id != resp.worker_id {
            return Err(format!(
                "Offer response mismatch for job '{}' (expected assignment '{}', worker '{}')",
                resp.job_id, record.assignment_id, record.worker_id
            ));
        }

        if !resp.accepted {
            let removed = store.active_by_job.remove(&resp.job_id);
            drop(store);
            if let (Some(reg), Some(rec)) = (registry, removed) {
                reg.release_resources(&rec.worker_id, rec.cpu_cores, rec.ram_mb)
                    .await;
            }
            job_manager.requeue_job(&resp.job_id).await?;
            return Ok(format!(
                "Worker '{}' rejected job '{}' ({}); requeued",
                resp.worker_id, resp.job_id, resp.reason
            ));
        }

        record.state = AssignmentState::Assigned;
        record.expires_at = Instant::now() + ack_timeout;
        let tx_opt = store.worker_streams.get(&resp.worker_id).cloned();
        drop(store);

        let job = job_manager
            .transition_status(&resp.job_id, JobStatus::Assigned)
            .await?;

        if let Some(tx) = tx_opt {
            let assignment = JobAssignment {
                assignment_id: resp.assignment_id.clone(),
                job_id: job.job_id.clone(),
                workload_id: job.workload_id.clone(),
                job_name: job.job_name.clone(),
                priority: job.priority,
                cpu_cores_required: job.cpu_cores_required,
                ram_mb_required: job.ram_mb_required,
                worker_id: resp.worker_id.clone(),
            };
            let directive = MasterJobDirective {
                directive: Some(Directive::Assignment(assignment)),
            };
            if tx.send(Ok(directive)).await.is_err() {
                let mut store = self.store.write().await;
                let removed = store.active_by_job.remove(&resp.job_id);
                drop(store);
                if let (Some(reg), Some(rec)) = (registry, removed) {
                    reg.release_resources(&rec.worker_id, rec.cpu_cores, rec.ram_mb)
                        .await;
                }
                let _ = job_manager.requeue_job(&resp.job_id).await;
                return Err(format!(
                    "Failed to send assignment to worker '{}'; requeued",
                    resp.worker_id
                ));
            }
        }

        Ok(format!(
            "Job '{}' assigned to worker '{}' (assignment '{}')",
            resp.job_id, resp.worker_id, resp.assignment_id
        ))
    }

    /// Processes a worker's JobAcknowledgement.
    pub async fn handle_job_acknowledgement(
        &self,
        ack: JobAcknowledgement,
        job_manager: &JobManager,
    ) -> Result<String, String> {
        self.handle_job_acknowledgement_with_registry(ack, job_manager, None)
            .await
    }

    /// Processes a worker's JobAcknowledgement and releases reserved resources on failure.
    pub async fn handle_job_acknowledgement_with_registry(
        &self,
        ack: JobAcknowledgement,
        job_manager: &JobManager,
        registry: Option<&WorkerRegistry>,
    ) -> Result<String, String> {
        let mut store = self.store.write().await;
        let Some(record) = store.active_by_job.get_mut(&ack.job_id) else {
            return Err(format!(
                "No active assignment found for job '{}'",
                ack.job_id
            ));
        };

        if record.assignment_id != ack.assignment_id || record.worker_id != ack.worker_id {
            return Err(format!("Acknowledgement mismatch for job '{}'", ack.job_id));
        }

        if record.state == AssignmentState::Acknowledged {
            return Ok(format!(
                "Duplicate acknowledgement ignored for job '{}' (assignment '{}')",
                ack.job_id, ack.assignment_id
            ));
        }

        if !ack.acknowledged {
            let removed = store.active_by_job.remove(&ack.job_id);
            drop(store);
            if let (Some(reg), Some(rec)) = (registry, removed) {
                reg.release_resources(&rec.worker_id, rec.cpu_cores, rec.ram_mb)
                    .await;
            }
            job_manager.requeue_job(&ack.job_id).await?;
            return Ok(format!(
                "Worker '{}' failed to acknowledge job '{}' ({}); requeued",
                ack.worker_id, ack.job_id, ack.message
            ));
        }

        record.state = AssignmentState::Acknowledged;
        Ok(format!(
            "Worker '{}' acknowledged assignment '{}' for job '{}'",
            ack.worker_id, ack.assignment_id, ack.job_id
        ))
    }

    /// Expires timed-out offers/unacknowledged assignments and requeues those jobs.
    pub async fn check_assignment_timeouts(&self, job_manager: &JobManager) -> Vec<String> {
        self.check_assignment_timeouts_with_registry(job_manager, None)
            .await
    }

    /// Expires timed-out offers/unacknowledged assignments, releases resources, and requeues those jobs.
    pub async fn check_assignment_timeouts_with_registry(
        &self,
        job_manager: &JobManager,
        registry: Option<&WorkerRegistry>,
    ) -> Vec<String> {
        let now = Instant::now();
        let expired_records: Vec<AssignmentRecord> = {
            let mut store = self.store.write().await;
            let expired: Vec<String> = store
                .active_by_job
                .iter()
                .filter(|(_, rec)| {
                    rec.state != AssignmentState::Acknowledged && now >= rec.expires_at
                })
                .map(|(job_id, _)| job_id.clone())
                .collect();

            let mut records = Vec::with_capacity(expired.len());
            for job_id in &expired {
                if let Some(rec) = store.active_by_job.remove(job_id) {
                    records.push(rec);
                }
            }
            records
        };

        let mut expired_jobs = Vec::with_capacity(expired_records.len());
        for rec in expired_records {
            if let Some(reg) = registry {
                reg.release_resources(&rec.worker_id, rec.cpu_cores, rec.ram_mb)
                    .await;
            }
            let _ = job_manager.requeue_job(&rec.job_id).await;
            expired_jobs.push(rec.job_id);
        }
        expired_jobs
    }

    /// Releases reservations for an offline worker and requeues its pending/assigned jobs.
    pub async fn handle_worker_offline(
        &self,
        worker_id: &str,
        job_manager: &JobManager,
    ) -> Vec<String> {
        self.handle_worker_offline_with_registry(worker_id, job_manager, None)
            .await
    }

    /// Releases reservations for an offline worker, frees registry resources, and requeues its jobs.
    pub async fn handle_worker_offline_with_registry(
        &self,
        worker_id: &str,
        job_manager: &JobManager,
        registry: Option<&WorkerRegistry>,
    ) -> Vec<String> {
        let affected_records: Vec<AssignmentRecord> = {
            let mut store = self.store.write().await;
            store.worker_streams.remove(worker_id);
            let affected: Vec<String> = store
                .active_by_job
                .iter()
                .filter(|(_, rec)| rec.worker_id == worker_id)
                .map(|(job_id, _)| job_id.clone())
                .collect();

            let mut records = Vec::with_capacity(affected.len());
            for job_id in &affected {
                if let Some(rec) = store.active_by_job.remove(job_id) {
                    records.push(rec);
                }
            }
            records
        };

        let mut affected_jobs = Vec::with_capacity(affected_records.len());
        for rec in affected_records {
            if let Some(reg) = registry {
                reg.release_resources(&rec.worker_id, rec.cpu_cores, rec.ram_mb)
                    .await;
            }
            let _ = job_manager.requeue_job(&rec.job_id).await;
            affected_jobs.push(rec.job_id);
        }
        affected_jobs
    }

    pub async fn get_reservation(&self, job_id: &str) -> Option<AssignmentRecord> {
        let store = self.store.read().await;
        store.active_by_job.get(job_id).cloned()
    }
}
