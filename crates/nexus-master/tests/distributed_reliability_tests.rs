use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus_master::assignment_manager::AssignmentManager;
use nexus_master::job::{JobStatus, JobSubmission};
use nexus_master::job_manager::JobManager;
use nexus_master::registry::{ConnectionStatus, WorkerRegistry};
use nexus_proto::v1::{JobOfferResponse, WorkerRegistration};
use nexus_scheduler::estimator::RuntimeEstimator;
use nexus_scheduler::features::build_runtime_features;
use nexus_scheduler::onnx_meta::OnnxMetaScheduler;
use nexus_scheduler::types::{JobRequest, WorkerSnapshot};

fn make_worker(id: &str, cpu: u32, ram_mb: u64) -> WorkerRegistration {
    WorkerRegistration {
        worker_id: id.to_string(),
        hostname: format!("host-{}", id),
        os_name: "Windows".to_string(),
        os_version: "11".to_string(),
        cpu_brand: "Intel Core i7".to_string(),
        cpu_cores: cpu,
        total_memory_mb: ram_mb,
        available_memory_mb: ram_mb,
        architecture: "x86_64".to_string(),
        agent_version: "0.1.0".to_string(),
        network_address: "127.0.0.1".to_string(),
        docker_available: true,
        supported_runtimes: vec!["docker".to_string()],
    }
}

fn make_job(id: &str, cpu: u32, ram_mb: u64, priority: u32) -> JobSubmission {
    JobSubmission {
        job_id: Some(id.to_string()),
        workload_id: "matrix_multiplication".to_string(),
        job_name: format!("job-{}", id),
        description: "Phase 6.3 reliability test".to_string(),
        priority,
        cpu_cores_required: cpu,
        ram_mb_required: ram_mb,
        input_files: vec![],
        parent_job_ids: vec![],
    }
}

#[tokio::test]
async fn test_concurrent_jobs_multi_worker_resource_accounting() {
    let registry = Arc::new(WorkerRegistry::new(3));
    let jm = Arc::new(JobManager::new());
    let am = Arc::new(AssignmentManager::new());

    registry.register(make_worker("w1", 4, 8192)).await.unwrap();
    registry
        .register(make_worker("w2", 8, 16384))
        .await
        .unwrap();
    registry
        .register(make_worker("w3", 16, 32768))
        .await
        .unwrap();

    // Concurrent job submissions
    let mut handles = Vec::new();
    for i in 0..12 {
        let jm_c = jm.clone();
        handles.push(tokio::spawn(async move {
            jm_c.submit_job(make_job(&format!("conc-{}", i), 2, 1024, (i % 5) + 1))
                .await
                .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let mut assigned_jobs = Vec::new();
    while let Some(job) = jm.pop_next_queued().await {
        let algo = if assigned_jobs.len() % 2 == 0 {
            "min-min"
        } else {
            "heft"
        };
        if let Some(_assign_id) = am
            .offer_job_with_scheduler(&job, &registry, &jm, Duration::from_secs(10), algo)
            .await
            .unwrap()
        {
            assigned_jobs.push(job.job_id);
        }
    }

    assert_eq!(assigned_jobs.len(), 12);

    // Verify no worker is overcommitted
    for w in registry.list_workers().await {
        assert!(w.reserved_cpu_cores <= w.cpu_cores);
        assert!(w.reserved_ram_mb <= w.available_memory_mb);
    }

    // Release all jobs and verify zero leaked resources
    for job_id in &assigned_jobs {
        am.release_job_resources(job_id, &registry).await;
    }
    for w in registry.list_workers().await {
        assert_eq!(w.reserved_cpu_cores, 0);
        assert_eq!(w.reserved_ram_mb, 0);
    }
}

#[tokio::test]
async fn test_failure_recovery_disconnect_timeout_rejection_duplicate() {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(make_worker("w-fail", 8, 8192))
        .await
        .unwrap();

    // 1. Rejection releases resources and requeues
    jm.submit_job(make_job("j-rej", 4, 2048, 5)).await.unwrap();
    let j1 = jm.pop_next_queued().await.unwrap();
    let a1 = am
        .offer_job_with_scheduler(&j1, &registry, &jm, Duration::from_secs(10), "fcfs")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        registry
            .get_worker("w-fail")
            .await
            .unwrap()
            .reserved_cpu_cores,
        4
    );

    am.handle_offer_response_with_registry(
        JobOfferResponse {
            assignment_id: a1,
            job_id: "j-rej".to_string(),
            worker_id: "w-fail".to_string(),
            accepted: false,
            reason: "simulated rejection".to_string(),
        },
        &jm,
        Some(&registry),
        Duration::from_secs(10),
    )
    .await
    .unwrap();
    assert_eq!(jm.get_job("j-rej").await.unwrap().status, JobStatus::Queued);
    assert_eq!(
        registry
            .get_worker("w-fail")
            .await
            .unwrap()
            .reserved_cpu_cores,
        0
    );

    // 2. Timeout releases resources and requeues
    let j1_again = jm.pop_next_queued().await.unwrap();
    am.offer_job_with_scheduler(&j1_again, &registry, &jm, Duration::from_millis(10), "fcfs")
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;
    let expired = am
        .check_assignment_timeouts_with_registry(&jm, Some(&registry))
        .await;
    assert_eq!(expired, vec!["j-rej".to_string()]);
    assert_eq!(
        registry
            .get_worker("w-fail")
            .await
            .unwrap()
            .reserved_cpu_cores,
        0
    );

    // 3. Worker offline releases resources and requeues
    let j1_third = jm.pop_next_queued().await.unwrap();
    am.offer_job_with_scheduler(&j1_third, &registry, &jm, Duration::from_secs(10), "fcfs")
        .await
        .unwrap()
        .unwrap();
    let requeued = am
        .handle_worker_offline_with_registry("w-fail", &jm, Some(&registry))
        .await;
    assert_eq!(requeued, vec!["j-rej".to_string()]);
    assert_eq!(
        registry
            .get_worker("w-fail")
            .await
            .unwrap()
            .reserved_cpu_cores,
        0
    );

    // 4. Duplicate release is idempotent
    am.release_job_resources("j-rej", &registry).await;
    am.release_job_resources("j-rej", &registry).await;
    assert_eq!(
        registry
            .get_worker("w-fail")
            .await
            .unwrap()
            .reserved_cpu_cores,
        0
    );
}

#[tokio::test]
async fn test_stress_increasing_concurrency_metrics() {
    for &batch_size in &[10usize, 25, 50] {
        let registry = WorkerRegistry::new(3);
        let jm = JobManager::new();
        let am = AssignmentManager::new();

        for w in 0..4 {
            registry
                .register(make_worker(&format!("sw-{}", w), 8, 16384))
                .await
                .unwrap();
        }

        let start = Instant::now();
        for i in 0..batch_size {
            jm.submit_job(make_job(&format!("s-{}-{}", batch_size, i), 2, 1024, 1))
                .await
                .unwrap();
        }

        let mut completed = 0usize;
        let mut rounds = 0usize;
        while completed < batch_size && rounds < 20 {
            rounds += 1;
            let mut active_round = Vec::new();
            while let Some(job) = jm.pop_next_queued().await {
                if let Some(_aid) = am
                    .offer_job_with_scheduler(
                        &job,
                        &registry,
                        &jm,
                        Duration::from_secs(10),
                        "min-min",
                    )
                    .await
                    .unwrap()
                {
                    active_round.push(job.job_id);
                } else {
                    break;
                }
            }
            for jid in active_round {
                am.release_job_resources(&jid, &registry).await;
                completed += 1;
            }
        }
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        println!(
            "[STRESS batch={}] submitted={} completed={} rounds={} makespan_ms={:.3}",
            batch_size, batch_size, completed, rounds, elapsed_ms
        );
        assert_eq!(completed, batch_size);
        for w in registry.list_workers().await {
            assert_eq!(w.reserved_cpu_cores, 0);
            assert_eq!(w.reserved_ram_mb, 0);
        }
    }
}

#[tokio::test]
async fn test_ai_meta_scheduler_concurrent_and_missing_telemetry() {
    let model_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\meta_scheduler_v4.onnx");
    let scaler_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\scaler.json");
    if !model_path.exists() || !scaler_path.exists() {
        println!("Skipping ONNX concurrent test: deployment_v4 artifacts not found");
        return;
    }

    let meta = Arc::new(OnnxMetaScheduler::load(model_path, scaler_path).unwrap());
    let mut handles = Vec::new();
    for t in 0..8 {
        let meta_c = meta.clone();
        handles.push(tokio::spawn(async move {
            let est = RuntimeEstimator::new();
            let workers = vec![WorkerSnapshot {
                worker_id: format!("w-{}", t),
                online: true,
                draining: false,
                maintenance: false,
                os_name: "Windows".to_string(),
                architecture: "x86_64".to_string(),
                docker_available: true,
                supported_runtimes: vec!["docker".to_string()],
                cpu_cores: 8,
                reserved_cpu_cores: 2,
                available_ram_mb: 16384,
                reserved_ram_mb: 2048,
                cpu_usage_percent: 25.0,
                has_gpu: false,
                network_mbps: 0.0, // missing telemetry
                latency_ms: 1.0,
                queue_wait_ms: 0.0,
                cached_workloads: vec![],
            }];
            let jobs = vec![JobRequest {
                job_id: format!("ai-{}", t),
                workload_id: "matrix_multiplication".to_string(),
                priority: 1,
                cpu_cores_required: 2,
                ram_mb_required: 1024,
                gpu_required: false,
                required_os: None,
                required_arch: None,
                required_runtime: None,
                input_size_bytes: 0,
                deadline_ms: None,
            }];
            let feats = build_runtime_features(&workers, &jobs, &est, 0.0, 0.0);
            let (algo, scores) = meta_c.select_algorithm(&feats).unwrap();
            assert!(scores.iter().all(|s| s.is_finite()));
            assert!(matches!(
                algo,
                "fcfs" | "round-robin" | "min-min" | "max-min" | "heft"
            ));
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let _ = ConnectionStatus::Online;
}
