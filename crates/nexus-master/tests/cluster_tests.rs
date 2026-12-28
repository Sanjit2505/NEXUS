use nexus_master::assignment_manager::AssignmentManager;
use nexus_master::job::JobSubmission;
use nexus_master::job_manager::JobManager;
use nexus_master::registry::{ConnectionStatus, WorkerRegistry};
use nexus_proto::v1::WorkerRegistration;

fn worker_reg(id: &str, cores: u32, ram_mb: u64) -> WorkerRegistration {
    WorkerRegistration {
        worker_id: id.to_string(),
        hostname: format!("laptop-{}", id),
        os_name: "Windows".to_string(),
        os_version: "11".to_string(),
        cpu_brand: "Intel i7".to_string(),
        cpu_cores: cores,
        total_memory_mb: ram_mb,
        available_memory_mb: ram_mb,
        architecture: "x86_64".to_string(),
        docker_available: true,
        agent_version: "0.1.0".to_string(),
        network_address: "192.168.1.10".to_string(),
        supported_runtimes: vec!["docker".to_string()],
    }
}

#[tokio::test]
async fn test_concurrent_multi_worker_registration_and_summary() {
    let reg = WorkerRegistry::new(3);
    let mut handles = Vec::new();
    for i in 0..5 {
        let r = reg.clone();
        handles.push(tokio::spawn(async move {
            r.register(worker_reg(&format!("w-{}", i), 4, 8192)).await
        }));
    }
    for h in handles {
        assert!(h.await.unwrap().is_ok());
    }
    let summary = reg.cluster_summary().await;
    assert_eq!(summary.total_workers, 5);
    assert_eq!(summary.online_workers, 5);
    assert_eq!(summary.total_cpu_cores, 20);
    assert_eq!(summary.available_cpu_cores, 20);
}

#[tokio::test]
async fn test_atomic_resource_reservation_prevents_overallocation() {
    let reg = WorkerRegistry::new(3);
    reg.register(worker_reg("w-1", 8, 16384)).await.unwrap();

    // Reserve 6 cores, 8192 MB
    assert!(reg.reserve_resources("w-1", 6, 8192).await.is_ok());
    // Trying to reserve another 4 cores must fail (only 2 free)
    assert!(reg.reserve_resources("w-1", 4, 1024).await.is_err());

    let summary = reg.cluster_summary().await;
    assert_eq!(summary.available_cpu_cores, 2);
    assert_eq!(summary.available_ram_mb, 8192);

    // Release and verify
    reg.release_resources("w-1", 6, 8192).await;
    let summary2 = reg.cluster_summary().await;
    assert_eq!(summary2.available_cpu_cores, 8);
    assert_eq!(summary2.available_ram_mb, 16384);
}

#[tokio::test]
async fn test_draining_and_maintenance_exclude_from_scheduling() {
    let reg = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    reg.register(worker_reg("w-drain", 8, 8192)).await.unwrap();
    reg.set_worker_status("w-drain", ConnectionStatus::Draining)
        .await
        .unwrap();

    let job = jm
        .submit_job(JobSubmission {
            job_id: Some("j-drain".to_string()),
            workload_id: "matrix_multiplication".to_string(),
            job_name: "matmul".to_string(),
            description: "test".to_string(),
            priority: 5,
            cpu_cores_required: 2,
            ram_mb_required: 512,
            input_files: vec![],
            ..Default::default()
        })
        .await
        .unwrap();

    let popped = jm.pop_next_queued().await.unwrap();
    let offered = am
        .offer_job_to_eligible_worker(&popped, &reg, &jm, std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        offered.is_none(),
        "DRAINING worker must not receive new jobs"
    );

    // Resume to ONLINE -> now eligible
    reg.set_worker_status("w-drain", ConnectionStatus::Online)
        .await
        .unwrap();
    let popped2 = jm.pop_next_queued().await.unwrap();
    let offered2 = am
        .offer_job_to_eligible_worker(&popped2, &reg, &jm, std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert!(offered2.is_some());
    assert_eq!(job.job_id, "j-drain");
}

#[tokio::test]
async fn test_maintenance_requeue_preserves_priority_and_no_duplicates() {
    let reg = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    reg.register(worker_reg("w-maint", 8, 8192)).await.unwrap();
    reg.set_worker_status("w-maint", ConnectionStatus::Maintenance)
        .await
        .unwrap();

    jm.submit_job(JobSubmission {
        job_id: Some("j-low".to_string()),
        workload_id: "matrix_multiplication".to_string(),
        job_name: "low".to_string(),
        description: "low".to_string(),
        priority: 1,
        cpu_cores_required: 2,
        ram_mb_required: 512,
        input_files: vec![],
        ..Default::default()
    })
    .await
    .unwrap();

    jm.submit_job(JobSubmission {
        job_id: Some("j-high".to_string()),
        workload_id: "matrix_multiplication".to_string(),
        job_name: "high".to_string(),
        description: "high".to_string(),
        priority: 10,
        cpu_cores_required: 2,
        ram_mb_required: 512,
        input_files: vec![],
        ..Default::default()
    })
    .await
    .unwrap();

    // Pop high-priority job, fail to offer because worker is in MAINTENANCE -> requeued
    let popped = jm.pop_next_queued().await.unwrap();
    assert_eq!(popped.job_id, "j-high");
    let offered = am
        .offer_job_to_eligible_worker(&popped, &reg, &jm, std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert!(offered.is_none());

    // Priority is preserved: j-high is still popped before j-low, and only 2 jobs exist
    assert_eq!(jm.list_jobs().await.len(), 2);
    reg.set_worker_status("w-maint", ConnectionStatus::Online)
        .await
        .unwrap();
    let next = jm.pop_next_queued().await.unwrap();
    assert_eq!(next.job_id, "j-high");
}
