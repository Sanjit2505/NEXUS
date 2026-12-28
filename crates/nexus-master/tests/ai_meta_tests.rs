use std::path::Path;

use nexus_scheduler::algorithms::create_scheduler;
use nexus_scheduler::estimator::RuntimeEstimator;
use nexus_scheduler::features::build_runtime_features;
use nexus_scheduler::onnx_meta::{OnnxMetaScheduler, ALGORITHMS};
use nexus_scheduler::types::{JobRequest, WorkerSnapshot};

#[test]
fn test_ai_meta_scheduler_enabled_and_fallback() {
    // 1. Missing model -> deterministic fallback to configured scheduler
    let fallback_algo = "fcfs";
    let loaded_missing = OnnxMetaScheduler::load("missing.onnx", "missing.json");
    assert!(loaded_missing.is_err());
    let fallback_sched = create_scheduler(fallback_algo).unwrap();
    assert_eq!(fallback_sched.name(), "fcfs");

    // 2. Valid model -> builds 18 runtime features and selects valid algorithm
    let model_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\meta_scheduler_v4.onnx");
    let scaler_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\scaler.json");
    if !model_path.exists() || !scaler_path.exists() {
        return;
    }

    let meta = OnnxMetaScheduler::load(model_path, scaler_path).unwrap();
    let workers = vec![WorkerSnapshot {
        worker_id: "w1".to_string(),
        online: true,
        draining: false,
        maintenance: false,
        os_name: "Windows".to_string(),
        architecture: "x86_64".to_string(),
        docker_available: true,
        supported_runtimes: vec!["docker".to_string()],
        cpu_cores: 8,
        reserved_cpu_cores: 0,
        available_ram_mb: 8192,
        reserved_ram_mb: 0,
        cpu_usage_percent: 10.0,
        has_gpu: false,
        network_mbps: 1000.0,
        latency_ms: 2.0,
        queue_wait_ms: 0.0,
        cached_workloads: vec![],
    }];
    let jobs = vec![JobRequest {
        job_id: "j1".to_string(),
        workload_id: "matrix_multiplication".to_string(),
        priority: 5,
        cpu_cores_required: 2,
        ram_mb_required: 512,
        gpu_required: false,
        required_os: None,
        required_arch: None,
        required_runtime: Some("docker".to_string()),
        input_size_bytes: 1_000_000,
        deadline_ms: None,
    }];

    let est = RuntimeEstimator::new();
    let feats = build_runtime_features(&workers, &jobs, &est, 0.0, 0.0);
    let (selected_algo, scores) = meta.select_algorithm(&feats).unwrap();
    assert!(ALGORITHMS.contains(&selected_algo));
    assert!(scores.iter().all(|s| s.is_finite()));
    assert!(create_scheduler(selected_algo).is_ok());
}
