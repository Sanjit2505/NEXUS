use std::time::Duration;

use nexus_master::assignment_manager::{AssignmentManager, AssignmentState};
use nexus_master::job::{JobStatus, JobSubmission};
use nexus_master::job_manager::JobManager;
use nexus_master::registry::WorkerRegistry;
use nexus_proto::v1::{JobAcknowledgement, JobOfferResponse, WorkerRegistration};

fn register_worker_req(id: &str, cores: u32, avail_ram_mb: u64) -> WorkerRegistration {
    WorkerRegistration {
        worker_id: id.to_string(),
        hostname: format!("host-{}", id),
        os_name: "Windows".to_string(),
        os_version: "10".to_string(),
        cpu_brand: "Intel i7".to_string(),
        cpu_cores: cores,
        total_memory_mb: 16384,
        available_memory_mb: avail_ram_mb,
        ..Default::default()
    }
}

fn submit_job_req(id: &str, cores: u32, ram_mb: u64) -> JobSubmission {
    JobSubmission {
        job_id: Some(id.to_string()),
        workload_id: "wl-test".to_string(),
        job_name: format!("job-{}", id),
        description: "Test job".to_string(),
        priority: 5,
        cpu_cores_required: cores,
        ram_mb_required: ram_mb,
        input_files: Vec::new(),
        ..Default::default()
    }
}

#[tokio::test]
async fn test_successful_assignment_and_acknowledgement() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w1", 8, 8192))
        .await
        .unwrap();
    let job = jm.submit_job(submit_job_req("j1", 4, 2048)).await.unwrap();
    let popped = jm.pop_next_queued().await.unwrap();
    assert_eq!(popped.job_id, job.job_id);

    let assign_id = am
        .offer_job_to_eligible_worker(&popped, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("should offer to w1");

    assert_eq!(jm.get_job("j1").await.unwrap().status, JobStatus::Offered);

    am.handle_offer_response(
        JobOfferResponse {
            assignment_id: assign_id.clone(),
            job_id: "j1".to_string(),
            worker_id: "w1".to_string(),
            accepted: true,
            reason: "ok".to_string(),
        },
        &jm,
        Duration::from_secs(10),
    )
    .await
    .unwrap();

    assert_eq!(jm.get_job("j1").await.unwrap().status, JobStatus::Assigned);

    am.handle_job_acknowledgement(
        JobAcknowledgement {
            assignment_id: assign_id.clone(),
            job_id: "j1".to_string(),
            worker_id: "w1".to_string(),
            acknowledged: true,
            message: "ack".to_string(),
        },
        &jm,
    )
    .await
    .unwrap();

    assert_eq!(
        am.get_reservation("j1").await.unwrap().state,
        AssignmentState::Acknowledged
    );
}

#[tokio::test]
async fn test_worker_rejection_requeues_job() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w1", 8, 8192))
        .await
        .unwrap();
    jm.submit_job(submit_job_req("j-rej", 2, 1024))
        .await
        .unwrap();
    let job = jm.pop_next_queued().await.unwrap();

    let assign_id = am
        .offer_job_to_eligible_worker(&job, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();

    am.handle_offer_response(
        JobOfferResponse {
            assignment_id: assign_id,
            job_id: "j-rej".to_string(),
            worker_id: "w1".to_string(),
            accepted: false,
            reason: "busy".to_string(),
        },
        &jm,
        Duration::from_secs(10),
    )
    .await
    .unwrap();

    assert_eq!(jm.get_job("j-rej").await.unwrap().status, JobStatus::Queued);
    assert!(am.get_reservation("j-rej").await.is_none());
}

#[tokio::test]
async fn test_insufficient_ram_and_cpu_not_offered() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w-small", 4, 2048))
        .await
        .unwrap();

    // Insufficient RAM
    jm.submit_job(submit_job_req("j-ram", 2, 4096))
        .await
        .unwrap();
    let job_ram = jm.pop_next_queued().await.unwrap();
    let res_ram = am
        .offer_job_to_eligible_worker(&job_ram, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap();
    assert!(res_ram.is_none());
    assert_eq!(jm.get_job("j-ram").await.unwrap().status, JobStatus::Queued);

    // Insufficient CPU
    jm.submit_job(submit_job_req("j-cpu", 8, 1024))
        .await
        .unwrap();
    let job_cpu = jm.pop_next_queued().await.unwrap();
    let res_cpu = am
        .offer_job_to_eligible_worker(&job_cpu, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap();
    assert!(res_cpu.is_none());
    assert_eq!(jm.get_job("j-cpu").await.unwrap().status, JobStatus::Queued);
}

#[tokio::test]
async fn test_worker_offline_during_assignment_requeues() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w-drop", 8, 8192))
        .await
        .unwrap();
    jm.submit_job(submit_job_req("j-drop", 2, 1024))
        .await
        .unwrap();
    let job = jm.pop_next_queued().await.unwrap();

    am.offer_job_to_eligible_worker(&job, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();

    let requeued = am.handle_worker_offline("w-drop", &jm).await;
    assert_eq!(requeued, vec!["j-drop".to_string()]);
    assert_eq!(
        jm.get_job("j-drop").await.unwrap().status,
        JobStatus::Queued
    );
    assert!(am.get_reservation("j-drop").await.is_none());
}

#[tokio::test]
async fn test_assignment_timeout_releases_reservation_and_requeues() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w-slow", 8, 8192))
        .await
        .unwrap();
    jm.submit_job(submit_job_req("j-to", 2, 1024))
        .await
        .unwrap();
    let job = jm.pop_next_queued().await.unwrap();

    am.offer_job_to_eligible_worker(&job, &registry, &jm, Duration::from_millis(30))
        .await
        .unwrap()
        .unwrap();

    tokio::time::sleep(Duration::from_millis(60)).await;
    let expired = am.check_assignment_timeouts(&jm).await;
    assert_eq!(expired, vec!["j-to".to_string()]);
    assert_eq!(jm.get_job("j-to").await.unwrap().status, JobStatus::Queued);
    assert!(am.get_reservation("j-to").await.is_none());
}

#[tokio::test]
async fn test_duplicate_assignment_prevented() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w1", 8, 8192))
        .await
        .unwrap();
    jm.submit_job(submit_job_req("j-dup", 2, 1024))
        .await
        .unwrap();
    let job = jm.pop_next_queued().await.unwrap();

    am.offer_job_to_eligible_worker(&job, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();

    let second = am
        .offer_job_to_eligible_worker(&job, &registry, &jm, Duration::from_secs(10))
        .await;
    assert!(second.is_err());
}

#[tokio::test]
async fn test_requeue_after_failed_acknowledgement() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w1", 8, 8192))
        .await
        .unwrap();
    jm.submit_job(submit_job_req("j-fail-ack", 2, 1024))
        .await
        .unwrap();
    let job = jm.pop_next_queued().await.unwrap();

    let assign_id = am
        .offer_job_to_eligible_worker(&job, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();

    am.handle_offer_response(
        JobOfferResponse {
            assignment_id: assign_id.clone(),
            job_id: "j-fail-ack".to_string(),
            worker_id: "w1".to_string(),
            accepted: true,
            reason: "ok".to_string(),
        },
        &jm,
        Duration::from_secs(10),
    )
    .await
    .unwrap();

    am.handle_job_acknowledgement(
        JobAcknowledgement {
            assignment_id: assign_id,
            job_id: "j-fail-ack".to_string(),
            worker_id: "w1".to_string(),
            acknowledged: false,
            message: "worker error".to_string(),
        },
        &jm,
    )
    .await
    .unwrap();

    assert_eq!(
        jm.get_job("j-fail-ack").await.unwrap().status,
        JobStatus::Queued
    );
    assert!(am.get_reservation("j-fail-ack").await.is_none());
}

#[tokio::test]
async fn test_resource_reservation_and_idempotent_release_lifecycle() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(register_worker_req("w-res", 8, 8192))
        .await
        .unwrap();
    jm.submit_job(submit_job_req("j-res-1", 4, 2048))
        .await
        .unwrap();
    let job = jm.pop_next_queued().await.unwrap();

    // Offering reserves CPU and RAM on the worker
    let assign_id = am
        .offer_job_with_scheduler(&job, &registry, &jm, Duration::from_secs(10), "min-min")
        .await
        .unwrap()
        .unwrap();

    let w = registry.get_worker("w-res").await.unwrap();
    assert_eq!(w.reserved_cpu_cores, 4);
    assert_eq!(w.reserved_ram_mb, 2048);

    // Rejection releases reserved resources
    am.handle_offer_response_with_registry(
        JobOfferResponse {
            assignment_id: assign_id,
            job_id: "j-res-1".to_string(),
            worker_id: "w-res".to_string(),
            accepted: false,
            reason: "busy".to_string(),
        },
        &jm,
        Some(&registry),
        Duration::from_secs(10),
    )
    .await
    .unwrap();

    let w = registry.get_worker("w-res").await.unwrap();
    assert_eq!(w.reserved_cpu_cores, 0);
    assert_eq!(w.reserved_ram_mb, 0);

    // Re-offer and then release idempotently on completion
    let job2 = jm.pop_next_queued().await.unwrap();
    am.offer_job_with_scheduler(&job2, &registry, &jm, Duration::from_secs(10), "heft")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        registry
            .get_worker("w-res")
            .await
            .unwrap()
            .reserved_cpu_cores,
        4
    );

    am.release_job_resources("j-res-1", &registry).await;
    am.release_job_resources("j-res-1", &registry).await; // duplicate call is a no-op
    let w = registry.get_worker("w-res").await.unwrap();
    assert_eq!(w.reserved_cpu_cores, 0);
    assert_eq!(w.reserved_ram_mb, 0);
}

#[tokio::test]
async fn test_scheduler_algorithm_routing_uses_selected_algorithm() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    // w-small has 4 cores, w-large has 16 cores
    registry
        .register(register_worker_req("w-small", 4, 8192))
        .await
        .unwrap();
    registry
        .register(register_worker_req("w-large", 16, 32768))
        .await
        .unwrap();

    jm.submit_job(submit_job_req("j-route", 2, 1024))
        .await
        .unwrap();
    let job = jm.pop_next_queued().await.unwrap();

    // Min-Min / HEFT should pick a valid eligible worker and reserve resources
    let assign_id = am
        .offer_job_with_scheduler(&job, &registry, &jm, Duration::from_secs(10), "heft")
        .await
        .unwrap();
    assert!(assign_id.is_some());
    let res = am.get_reservation("j-route").await.unwrap();
    assert!(res.worker_id == "w-small" || res.worker_id == "w-large");
    let w = registry.get_worker(&res.worker_id).await.unwrap();
    assert_eq!(w.reserved_cpu_cores, 2);
    assert_eq!(w.reserved_ram_mb, 1024);
}
