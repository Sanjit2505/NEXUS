use nexus_scheduler::algorithms::{
    create_scheduler, FcfsScheduler, RoundRobinScheduler, Scheduler,
};
use nexus_scheduler::benchmark::{run_benchmark_suite, to_csv, to_json};
use nexus_scheduler::estimator::{PerformanceRecord, RuntimeEstimator};
use nexus_scheduler::objective::{ObjectiveMetrics, ObjectiveWeights};
use nexus_scheduler::types::{filter_eligible_workers, JobRequest, WorkerSnapshot};

fn sample_job(id: &str, cpu: u32, ram_mb: u64, input_bytes: u64) -> JobRequest {
    JobRequest {
        job_id: id.to_string(),
        workload_id: "matrix_multiplication".to_string(),
        priority: 5,
        cpu_cores_required: cpu,
        ram_mb_required: ram_mb,
        gpu_required: false,
        required_os: None,
        required_arch: None,
        required_runtime: Some("docker".to_string()),
        input_size_bytes: input_bytes,
        deadline_ms: Some(5000),
    }
}

fn sample_worker(
    id: &str,
    cores: u32,
    ram_mb: u64,
    net_mbps: f64,
    queue_ms: f64,
) -> WorkerSnapshot {
    WorkerSnapshot {
        worker_id: id.to_string(),
        online: true,
        draining: false,
        maintenance: false,
        os_name: "Windows".to_string(),
        architecture: "x86_64".to_string(),
        docker_available: true,
        supported_runtimes: vec!["docker".to_string()],
        cpu_cores: cores,
        reserved_cpu_cores: 0,
        available_ram_mb: ram_mb,
        reserved_ram_mb: 0,
        cpu_usage_percent: 10.0,
        has_gpu: false,
        network_mbps: net_mbps,
        latency_ms: 2.0,
        queue_wait_ms: queue_ms,
        cached_workloads: vec![],
    }
}

#[test]
fn test_eligibility_filtering() {
    let job = sample_job("j1", 4, 2048, 1024);
    let mut w_off = sample_worker("w-off", 8, 8192, 100.0, 0.0);
    w_off.online = false;
    let mut w_small = sample_worker("w-small", 2, 8192, 100.0, 0.0);
    w_small.cpu_cores = 2;
    let w_ok = sample_worker("w-ok", 8, 8192, 100.0, 0.0);

    let res = filter_eligible_workers(&job, &[w_off, w_small, w_ok]);
    assert_eq!(res.eligible.len(), 1);
    assert_eq!(res.eligible[0].worker_id, "w-ok");
    assert_eq!(res.rejected.len(), 2);
}

#[test]
fn test_fcfs_and_round_robin() {
    let job = sample_job("j1", 2, 512, 1024);
    let w1 = sample_worker("w1", 4, 4096, 100.0, 0.0);
    let w2 = sample_worker("w2", 4, 4096, 100.0, 0.0);
    let workers = vec![w1, w2];

    let fcfs = FcfsScheduler::default();
    assert_eq!(
        fcfs.select_worker(&job, &workers)
            .unwrap()
            .selected_worker_id,
        "w1"
    );

    let rr = RoundRobinScheduler::default();
    assert_eq!(
        rr.select_worker(&job, &workers).unwrap().selected_worker_id,
        "w1"
    );
    assert_eq!(
        rr.select_worker(&job, &workers).unwrap().selected_worker_id,
        "w2"
    );
    assert_eq!(
        rr.select_worker(&job, &workers).unwrap().selected_worker_id,
        "w1"
    );
}

#[test]
fn test_min_min_and_heft_prefer_faster_worker() {
    let job = sample_job("j1", 2, 512, 10_000_000);
    let slow = sample_worker("w-slow", 4, 4096, 10.0, 200.0);
    let fast = sample_worker("w-fast", 4, 4096, 1000.0, 0.0);
    let workers = vec![slow, fast];

    for algo in ["min-min", "max-min", "heft"] {
        let sched = create_scheduler(algo).unwrap();
        let sel = sched.select_worker(&job, &workers).unwrap();
        assert_eq!(
            sel.selected_worker_id, "w-fast",
            "algo={} should pick w-fast",
            algo
        );
    }
}

#[test]
fn test_runtime_estimator_history_and_cache() {
    let mut est = RuntimeEstimator::new();
    let job = sample_job("j1", 2, 512, 1_000_000);
    let mut w = sample_worker("w1", 4, 4096, 100.0, 0.0);

    est.record(PerformanceRecord {
        workload_id: "matrix_multiplication".to_string(),
        worker_id: "w1".to_string(),
        cpu_cores: 2,
        input_size_bytes: 1_000_000,
        duration_ms: 42.0,
        success: true,
    });
    assert!((est.estimate_compute_ms(&job, &w) - 42.0).abs() < f64::EPSILON);

    let uncached_tx = est.estimate_transfer_ms(&job, &w);
    w.cached_workloads.push("matrix_multiplication".to_string());
    let cached_tx = est.estimate_transfer_ms(&job, &w);
    assert!(cached_tx < uncached_tx);
}

#[test]
fn test_objective_normalization_and_benchmark_export() {
    let weights = ObjectiveWeights::default();
    assert!(weights.validate().is_ok());

    let scores = weights.score_normalized(&[
        ObjectiveMetrics {
            latency_ms: 100.0,
            energy_j: 10.0,
            resource_cost: 1.0,
            deadline_risk: 0.0,
        },
        ObjectiveMetrics {
            latency_ms: 200.0,
            energy_j: 20.0,
            resource_cost: 2.0,
            deadline_risk: 1.0,
        },
    ]);
    assert!(scores[0] < scores[1]);

    let jobs = vec![
        sample_job("j1", 2, 512, 1024),
        sample_job("j2", 2, 512, 2048),
    ];
    let workers = vec![
        sample_worker("w1", 4, 4096, 100.0, 0.0),
        sample_worker("w2", 4, 4096, 500.0, 0.0),
    ];
    let bench = run_benchmark_suite(&jobs, &workers);
    assert_eq!(bench.len(), 5);
    assert!(to_csv(&bench).contains("heft"));
    assert!(to_json(&bench).unwrap().contains("min-min"));
}

#[test]
fn test_batch_min_min_vs_max_min_and_heft_upward_ranks() {
    use nexus_scheduler::algorithms::{
        compute_upward_ranks, HeftScheduler, MaxMinScheduler, MinMinScheduler,
    };
    use std::collections::HashMap;

    let jobs = vec![
        sample_job("j-small", 2, 512, 1_000),
        sample_job("j-large", 2, 512, 10_000_000),
    ];
    let workers = vec![sample_worker("w1", 4, 4096, 100.0, 0.0)];

    let min_sel = MinMinScheduler::default().select_batch(&jobs, &workers, None);
    let max_sel = MaxMinScheduler::default().select_batch(&jobs, &workers, None);
    assert_eq!(min_sel[0].job_id, "j-small");
    assert_eq!(max_sel[0].job_id, "j-large");

    let mut costs = HashMap::new();
    costs.insert("j-small".to_string(), 10.0);
    costs.insert("j-large".to_string(), 5.0);
    costs.insert("j-child".to_string(), 50.0);
    let mut succs = HashMap::new();
    succs.insert("j-small".to_string(), vec!["j-child".to_string()]);

    let ranks = compute_upward_ranks(&costs, &succs, 1.0);
    assert!(ranks["j-small"] > ranks["j-large"]);

    let heft_sel = HeftScheduler::default().select_batch(&jobs, &workers, Some(&ranks));
    assert_eq!(heft_sel[0].job_id, "j-small");
}

#[test]
fn test_build_runtime_features_18_schema() {
    use nexus_scheduler::features::build_runtime_features;
    let w1 = sample_worker("w1", 8, 8192, 1000.0, 0.0);
    let mut w2 = sample_worker("w2", 4, 8192, 250.0, 0.0);
    w2.network_mbps = 250.0;
    let j1 = sample_job("j1", 2, 4096, 1_000_000);
    let j2 = sample_job("j2", 4, 4096, 2_000_000);

    let est = RuntimeEstimator::new();
    let feats = build_runtime_features(&[w1, w2], &[j1, j2], &est, 0.5, 10.0);
    assert_eq!(feats.len(), 18);
    assert_eq!(feats[1], 1.0); // heterogeneous
    assert_eq!(feats[2], 2.0); // num_tasks
    assert_eq!(feats[3], 2.0); // num_workers
    assert_eq!(feats[5], 200.0); // total_mem_capacity = 2 * 100
    assert!((feats[14] - 0.5).abs() < 1e-6); // dep_ratio
}
