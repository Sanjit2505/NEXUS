use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::sync::Arc;

use chrono::Utc;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::job::{Job, JobStatus, JobSubmission};

#[derive(Debug, Clone, Eq, PartialEq)]
struct QueuedJobEntry {
    priority: u32,
    sequence: u64,
    job_id: String,
}

impl Ord for QueuedJobEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Higher priority first; break ties FIFO (smaller sequence first)
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

impl PartialOrd for QueuedJobEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Default)]
struct JobStore {
    jobs: HashMap<String, Job>,
    queue: BinaryHeap<QueuedJobEntry>,
    next_sequence: u64,
}

#[derive(Debug, Clone, Default)]
pub struct JobManager {
    store: Arc<RwLock<JobStore>>,
}

impl JobManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates a job submission.
    pub fn validate_submission(sub: &JobSubmission) -> Result<(), String> {
        if let Some(ref id) = sub.job_id {
            if id.trim().is_empty() {
                return Err("job_id must not be empty when provided".to_string());
            }
            if id.len() > 128 {
                return Err("job_id exceeds maximum length of 128 characters".to_string());
            }
        }
        if sub.workload_id.trim().is_empty() {
            return Err("workload_id must not be empty".to_string());
        }
        if sub.job_name.trim().is_empty() {
            return Err("job_name must not be empty".to_string());
        }
        if sub.cpu_cores_required == 0 {
            return Err("cpu_cores_required must be greater than 0".to_string());
        }
        if sub.ram_mb_required == 0 {
            return Err("ram_mb_required must be greater than 0".to_string());
        }
        Ok(())
    }

    /// Submits a new job into the thread-safe priority queue.
    pub async fn submit_job(&self, sub: JobSubmission) -> Result<Job, String> {
        Self::validate_submission(&sub)?;

        let job_id = sub
            .job_id
            .unwrap_or_else(|| format!("job-{}", &Uuid::new_v4().to_string()[..8]));

        let mut store = self.store.write().await;
        if store.jobs.contains_key(&job_id) {
            return Err(format!("Duplicate job_id rejected: '{}'", job_id));
        }

        let job = Job {
            job_id: job_id.clone(),
            workload_id: sub.workload_id,
            job_name: sub.job_name,
            description: sub.description,
            priority: sub.priority,
            cpu_cores_required: sub.cpu_cores_required,
            ram_mb_required: sub.ram_mb_required,
            input_files: sub.input_files,
            parent_job_ids: sub.parent_job_ids,
            created_at: Utc::now(),
            status: JobStatus::Queued,
            container_id: None,
            last_exit_code: None,
            failure_reason: None,
        };

        let seq = store.next_sequence;
        store.next_sequence += 1;

        store.jobs.insert(job_id.clone(), job.clone());
        store.queue.push(QueuedJobEntry {
            priority: job.priority,
            sequence: seq,
            job_id,
        });

        Ok(job)
    }

    /// Returns a job by its ID.
    pub async fn get_job(&self, job_id: &str) -> Option<Job> {
        let store = self.store.read().await;
        store.jobs.get(job_id).cloned()
    }

    /// Lists all jobs sorted by priority (descending) then creation time (ascending).
    pub async fn list_jobs(&self) -> Vec<Job> {
        let store = self.store.read().await;
        let mut jobs: Vec<Job> = store.jobs.values().cloned().collect();
        jobs.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then_with(|| a.created_at.cmp(&b.created_at))
        });
        jobs
    }

    /// Pops the highest-priority QUEUED job from the queue.
    /// Skips entries that are no longer in QUEUED state (e.g. cancelled).
    pub async fn pop_next_queued(&self) -> Option<Job> {
        let mut store = self.store.write().await;
        while let Some(entry) = store.queue.pop() {
            if let Some(job) = store.jobs.get(&entry.job_id) {
                if job.status == JobStatus::Queued {
                    return Some(job.clone());
                }
            }
        }
        None
    }

    /// Transitions a job to a new lifecycle state if the transition is valid.
    pub async fn transition_status(
        &self,
        job_id: &str,
        new_status: JobStatus,
    ) -> Result<Job, String> {
        let mut store = self.store.write().await;
        let job = store
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| format!("Job '{}' not found", job_id))?;

        let valid = matches!(
            (job.status, new_status),
            (JobStatus::Queued, JobStatus::Offered)
                | (JobStatus::Queued, JobStatus::Cancelled)
                | (JobStatus::Offered, JobStatus::Assigned)
                | (JobStatus::Offered, JobStatus::Queued)
                | (JobStatus::Offered, JobStatus::Cancelled)
                | (JobStatus::Assigned, JobStatus::Transferring)
                | (JobStatus::Assigned, JobStatus::Running)
                | (JobStatus::Assigned, JobStatus::Queued)
                | (JobStatus::Assigned, JobStatus::Failed)
                | (JobStatus::Assigned, JobStatus::Cancelled)
                | (JobStatus::Transferring, JobStatus::Ready)
                | (JobStatus::Transferring, JobStatus::Failed)
                | (JobStatus::Transferring, JobStatus::Cancelled)
                | (JobStatus::Ready, JobStatus::Starting)
                | (JobStatus::Ready, JobStatus::Running)
                | (JobStatus::Ready, JobStatus::Failed)
                | (JobStatus::Ready, JobStatus::Cancelled)
                | (JobStatus::Starting, JobStatus::Running)
                | (JobStatus::Starting, JobStatus::Failed)
                | (JobStatus::Starting, JobStatus::Cancelled)
                | (JobStatus::Running, JobStatus::CollectingResults)
                | (JobStatus::Running, JobStatus::Completed)
                | (JobStatus::Running, JobStatus::Failed)
                | (JobStatus::Running, JobStatus::Cancelled)
                | (JobStatus::CollectingResults, JobStatus::Completed)
                | (JobStatus::CollectingResults, JobStatus::Failed)
                | (JobStatus::CollectingResults, JobStatus::Cancelled)
        );

        if !valid {
            return Err(format!(
                "Invalid status transition for '{}': {} -> {}",
                job_id, job.status, new_status
            ));
        }

        job.status = new_status;
        Ok(job.clone())
    }

    /// Updates execution metadata (container_id, exit_code, failure_reason) on a job.
    pub async fn update_execution_info(
        &self,
        job_id: &str,
        container_id: Option<String>,
        exit_code: Option<i64>,
        failure_reason: Option<String>,
    ) {
        let mut store = self.store.write().await;
        if let Some(job) = store.jobs.get_mut(job_id) {
            if container_id.is_some() {
                job.container_id = container_id;
            }
            if exit_code.is_some() {
                job.last_exit_code = exit_code;
            }
            if failure_reason.is_some() {
                job.failure_reason = failure_reason;
            }
        }
    }

    /// Cancels a job if it is not already in a terminal state.
    pub async fn cancel_job(&self, job_id: &str) -> Result<Job, String> {
        self.transition_status(job_id, JobStatus::Cancelled).await
    }

    /// Requeues an OFFERED or ASSIGNED job back to QUEUED and pushes it onto the priority queue.
    pub async fn requeue_job(&self, job_id: &str) -> Result<Job, String> {
        let mut store = self.store.write().await;
        let (priority, job_clone) = {
            let job = store
                .jobs
                .get_mut(job_id)
                .ok_or_else(|| format!("Job '{}' not found", job_id))?;

            if !matches!(
                job.status,
                JobStatus::Queued | JobStatus::Offered | JobStatus::Assigned
            ) {
                return Err(format!(
                    "Cannot requeue job '{}' from status {}",
                    job_id, job.status
                ));
            }
            job.status = JobStatus::Queued;
            (job.priority, job.clone())
        };

        let seq = store.next_sequence;
        store.next_sequence += 1;
        store.queue.push(QueuedJobEntry {
            priority,
            sequence: seq,
            job_id: job_id.to_string(),
        });

        Ok(job_clone)
    }
}
