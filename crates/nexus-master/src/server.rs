use std::time::Duration;

use nexus_proto::v1::nexus_control_server::NexusControl;
use nexus_proto::v1::{
    AckResponse, Heartbeat, HeartbeatResponse, JobAcknowledgement, JobExecutionStatusUpdate,
    JobOfferResponse, MasterJobDirective, WorkerRegistration, WorkerRegistrationResponse,
    WorkerSubscribeRequest,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use crate::assignment_manager::AssignmentManager;
use crate::job::JobStatus;
use crate::job_manager::JobManager;
use crate::registry::WorkerRegistry;

pub struct NexusControlService {
    registry: WorkerRegistry,
    job_manager: JobManager,
    assignment_manager: AssignmentManager,
    ack_timeout: Duration,
}

impl NexusControlService {
    pub fn new(
        registry: WorkerRegistry,
        job_manager: JobManager,
        assignment_manager: AssignmentManager,
    ) -> Self {
        Self {
            registry,
            job_manager,
            assignment_manager,
            ack_timeout: Duration::from_secs(10),
        }
    }
}

#[tonic::async_trait]
impl NexusControl for NexusControlService {
    type SubscribeAssignmentsStream = ReceiverStream<Result<MasterJobDirective, Status>>;

    async fn register_worker(
        &self,
        request: Request<WorkerRegistration>,
    ) -> Result<Response<WorkerRegistrationResponse>, Status> {
        let req = request.into_inner();
        let worker_id = req.worker_id.clone();
        let hostname = req.hostname.clone();

        match self.registry.register(req).await {
            Ok(msg) => {
                info!(worker_id = %worker_id, hostname = %hostname, "{}", msg);
                Ok(Response::new(WorkerRegistrationResponse {
                    accepted: true,
                    message: msg,
                    heartbeat_interval_secs: self.registry.heartbeat_interval_secs(),
                }))
            }
            Err(err) => {
                warn!(worker_id = %worker_id, "Registration rejected: {}", err);
                Ok(Response::new(WorkerRegistrationResponse {
                    accepted: false,
                    message: err,
                    heartbeat_interval_secs: self.registry.heartbeat_interval_secs(),
                }))
            }
        }
    }

    async fn send_heartbeat(
        &self,
        request: Request<Heartbeat>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let hb = request.into_inner();
        let worker_id = hb.worker_id.clone();

        match self.registry.record_heartbeat(hb).await {
            Ok(msg) => Ok(Response::new(HeartbeatResponse {
                acknowledged: true,
                message: msg,
            })),
            Err(err) => {
                warn!(worker_id = %worker_id, "Heartbeat rejected: {}", err);
                Ok(Response::new(HeartbeatResponse {
                    acknowledged: false,
                    message: err,
                }))
            }
        }
    }

    async fn subscribe_assignments(
        &self,
        request: Request<WorkerSubscribeRequest>,
    ) -> Result<Response<Self::SubscribeAssignmentsStream>, Status> {
        let worker_id = request.into_inner().worker_id;
        let (tx, rx) = mpsc::channel(32);
        self.assignment_manager
            .register_worker_stream(worker_id.clone(), tx)
            .await;
        info!(worker_id = %worker_id, "Worker subscribed to job assignment stream");
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn respond_job_offer(
        &self,
        request: Request<JobOfferResponse>,
    ) -> Result<Response<AckResponse>, Status> {
        let resp = request.into_inner();
        match self
            .assignment_manager
            .handle_offer_response_with_registry(
                resp,
                &self.job_manager,
                Some(&self.registry),
                self.ack_timeout,
            )
            .await
        {
            Ok(msg) => {
                info!("{}", msg);
                Ok(Response::new(AckResponse {
                    ok: true,
                    message: msg,
                }))
            }
            Err(err) => {
                warn!("Offer response error: {}", err);
                Ok(Response::new(AckResponse {
                    ok: false,
                    message: err,
                }))
            }
        }
    }

    async fn acknowledge_job_assignment(
        &self,
        request: Request<JobAcknowledgement>,
    ) -> Result<Response<AckResponse>, Status> {
        let ack = request.into_inner();
        match self
            .assignment_manager
            .handle_job_acknowledgement_with_registry(ack, &self.job_manager, Some(&self.registry))
            .await
        {
            Ok(msg) => {
                info!("{}", msg);
                Ok(Response::new(AckResponse {
                    ok: true,
                    message: msg,
                }))
            }
            Err(err) => {
                warn!("Job acknowledgement error: {}", err);
                Ok(Response::new(AckResponse {
                    ok: false,
                    message: err,
                }))
            }
        }
    }

    async fn report_job_status(
        &self,
        request: Request<JobExecutionStatusUpdate>,
    ) -> Result<Response<AckResponse>, Status> {
        let upd = request.into_inner();
        let parsed_status = match upd.status.as_str() {
            "STARTING" => Some(JobStatus::Starting),
            "RUNNING" => Some(JobStatus::Running),
            "COLLECTING_RESULTS" => Some(JobStatus::CollectingResults),
            "COMPLETED" => Some(JobStatus::Completed),
            "FAILED" => Some(JobStatus::Failed),
            "CANCELLED" => Some(JobStatus::Cancelled),
            _ => None,
        };

        let Some(new_status) = parsed_status else {
            return Ok(Response::new(AckResponse {
                ok: false,
                message: format!("Unknown execution status '{}'", upd.status),
            }));
        };

        let container_id = if upd.container_id.is_empty() {
            None
        } else {
            Some(upd.container_id.clone())
        };
        let exit_code = if matches!(new_status, JobStatus::Completed | JobStatus::Failed) {
            Some(upd.exit_code)
        } else {
            None
        };
        let failure_reason = if new_status == JobStatus::Failed && !upd.message.is_empty() {
            Some(upd.message.clone())
        } else {
            None
        };

        self.job_manager
            .update_execution_info(&upd.job_id, container_id, exit_code, failure_reason)
            .await;

        match self
            .job_manager
            .transition_status(&upd.job_id, new_status)
            .await
        {
            Ok(job) => {
                info!(
                    job_id = %job.job_id,
                    worker_id = %upd.worker_id,
                    container_id = %upd.container_id,
                    status = %job.status,
                    "Job execution status updated"
                );
                Ok(Response::new(AckResponse {
                    ok: true,
                    message: format!("Status updated to {}", job.status),
                }))
            }
            Err(err) => {
                warn!(job_id = %upd.job_id, "Failed to update job status: {}", err);
                Ok(Response::new(AckResponse {
                    ok: false,
                    message: err,
                }))
            }
        }
    }
}
