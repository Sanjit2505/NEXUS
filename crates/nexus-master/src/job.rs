use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobStatus {
    Queued,
    Offered,
    Assigned,
    Transferring,
    Ready,
    Starting,
    Running,
    CollectingResults,
    Completed,
    Failed,
    Cancelled,
}

impl std::fmt::Display for JobStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobStatus::Queued => write!(f, "QUEUED"),
            JobStatus::Offered => write!(f, "OFFERED"),
            JobStatus::Assigned => write!(f, "ASSIGNED"),
            JobStatus::Transferring => write!(f, "TRANSFERRING"),
            JobStatus::Ready => write!(f, "READY"),
            JobStatus::Starting => write!(f, "STARTING"),
            JobStatus::Running => write!(f, "RUNNING"),
            JobStatus::CollectingResults => write!(f, "COLLECTING_RESULTS"),
            JobStatus::Completed => write!(f, "COMPLETED"),
            JobStatus::Failed => write!(f, "FAILED"),
            JobStatus::Cancelled => write!(f, "CANCELLED"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputFileMetadata {
    pub filename: String,
    pub size_bytes: u64,
    pub checksum: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub job_id: String,
    pub workload_id: String,
    pub job_name: String,
    pub description: String,
    pub priority: u32,
    pub cpu_cores_required: u32,
    pub ram_mb_required: u64,
    pub input_files: Vec<InputFileMetadata>,
    pub parent_job_ids: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub status: JobStatus,
    pub container_id: Option<String>,
    pub last_exit_code: Option<i64>,
    pub failure_reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct JobSubmission {
    pub job_id: Option<String>,
    pub workload_id: String,
    pub job_name: String,
    pub description: String,
    pub priority: u32,
    pub cpu_cores_required: u32,
    pub ram_mb_required: u64,
    pub input_files: Vec<InputFileMetadata>,
    pub parent_job_ids: Vec<String>,
}
