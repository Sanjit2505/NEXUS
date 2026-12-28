use std::collections::HashMap;
use std::sync::Arc;

use nexus_proto::v1::{JobAcknowledgement, JobAssignment, JobOffer, JobOfferResponse};
use tokio::sync::Mutex;

#[derive(Debug, Default)]
struct WorkerResourceState {
    reserved_cpu_cores: u32,
    reserved_ram_mb: u64,
    /// Tracks reservations by assignment_id: (cpu_cores, ram_mb)
    reservations: HashMap<String, (u32, u64)>,
    /// Tracks acknowledged assignments by assignment_id for idempotency
    acknowledged: HashMap<String, JobAssignment>,
}

#[derive(Debug, Clone, Default)]
pub struct WorkerAssignmentHandler {
    state: Arc<Mutex<WorkerResourceState>>,
}

impl WorkerAssignmentHandler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Evaluates a JobOffer against available CPU and RAM, reserving resources if accepted.
    pub async fn handle_offer(
        &self,
        offer: &JobOffer,
        total_cpu_cores: u32,
        available_ram_mb: u64,
    ) -> JobOfferResponse {
        let mut state = self.state.lock().await;

        if state.reservations.contains_key(&offer.assignment_id) {
            return JobOfferResponse {
                assignment_id: offer.assignment_id.clone(),
                job_id: offer.job_id.clone(),
                worker_id: offer.worker_id.clone(),
                accepted: true,
                reason: "Duplicate offer already reserved".to_string(),
            };
        }

        let free_cpu = total_cpu_cores.saturating_sub(state.reserved_cpu_cores);
        let free_ram = available_ram_mb.saturating_sub(state.reserved_ram_mb);

        if free_cpu < offer.cpu_cores_required {
            return JobOfferResponse {
                assignment_id: offer.assignment_id.clone(),
                job_id: offer.job_id.clone(),
                worker_id: offer.worker_id.clone(),
                accepted: false,
                reason: format!(
                    "Insufficient CPU: required {}, available {}",
                    offer.cpu_cores_required, free_cpu
                ),
            };
        }

        if free_ram < offer.ram_mb_required {
            return JobOfferResponse {
                assignment_id: offer.assignment_id.clone(),
                job_id: offer.job_id.clone(),
                worker_id: offer.worker_id.clone(),
                accepted: false,
                reason: format!(
                    "Insufficient RAM: required {} MB, available {} MB",
                    offer.ram_mb_required, free_ram
                ),
            };
        }

        state.reserved_cpu_cores += offer.cpu_cores_required;
        state.reserved_ram_mb += offer.ram_mb_required;
        state.reservations.insert(
            offer.assignment_id.clone(),
            (offer.cpu_cores_required, offer.ram_mb_required),
        );

        JobOfferResponse {
            assignment_id: offer.assignment_id.clone(),
            job_id: offer.job_id.clone(),
            worker_id: offer.worker_id.clone(),
            accepted: true,
            reason: "Resources reserved".to_string(),
        }
    }

    /// Handles a JobAssignment idempotently and returns a JobAcknowledgement (no execution in Phase 2.2).
    pub async fn handle_assignment(&self, assignment: &JobAssignment) -> JobAcknowledgement {
        let mut state = self.state.lock().await;

        if state.acknowledged.contains_key(&assignment.assignment_id) {
            return JobAcknowledgement {
                assignment_id: assignment.assignment_id.clone(),
                job_id: assignment.job_id.clone(),
                worker_id: assignment.worker_id.clone(),
                acknowledged: true,
                message: "Duplicate assignment acknowledged idempotently".to_string(),
            };
        }

        state
            .acknowledged
            .insert(assignment.assignment_id.clone(), assignment.clone());

        JobAcknowledgement {
            assignment_id: assignment.assignment_id.clone(),
            job_id: assignment.job_id.clone(),
            worker_id: assignment.worker_id.clone(),
            acknowledged: true,
            message: "Assignment acknowledged (execution deferred to Phase 3)".to_string(),
        }
    }

    /// Releases reserved CPU and RAM for an assignment after execution/result collection.
    pub async fn release_resources(&self, assignment_id: &str) {
        let mut state = self.state.lock().await;
        if let Some((cpu, ram)) = state.reservations.remove(assignment_id) {
            state.reserved_cpu_cores = state.reserved_cpu_cores.saturating_sub(cpu);
            state.reserved_ram_mb = state.reserved_ram_mb.saturating_sub(ram);
        }
    }

    pub async fn reserved_resources(&self) -> (u32, u64) {
        let state = self.state.lock().await;
        (state.reserved_cpu_cores, state.reserved_ram_mb)
    }
}
