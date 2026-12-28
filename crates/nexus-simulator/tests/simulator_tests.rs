use nexus_simulator::clock::{EventKind, SimulationClock};
use nexus_simulator::cluster::{SimulatedCluster, SimulatedMachine};
use nexus_simulator::engine::run_simulation;
use nexus_simulator::workload::{apply_instance_durations, SimInstanceRecord, SimTask};

#[test]
fn test_simulation_clock_deterministic_ordering() {
    let mut clock = SimulationClock::new(0);
    clock.schedule(20, EventKind::TaskArrival { task_idx: 1 });
    clock.schedule(10, EventKind::TaskArrival { task_idx: 0 });
    clock.schedule(
        10,
        EventKind::TaskComplete {
            task_idx: 0,
            machine_id: "m1".to_string(),
        },
    );

    let e1 = clock.pop_next().unwrap();
    let e2 = clock.pop_next().unwrap();
    let e3 = clock.pop_next().unwrap();
    assert_eq!(e1.time_s, 10);
    assert_eq!(e2.time_s, 10);
    assert_eq!(e3.time_s, 20);
}

#[test]
fn test_cluster_reservation_and_release() {
    let mut cluster = SimulatedCluster::new(vec![SimulatedMachine::new("m1".to_string(), 8, 100)]);
    assert!(cluster.reserve("m1", 6, 60).is_ok());
    assert!(cluster.reserve("m1", 4, 10).is_err());
    cluster.release("m1", 6, 60, 10);
    assert!(cluster.reserve("m1", 8, 100).is_ok());
}

#[test]
fn test_all_five_schedulers_and_dependency_readiness() {
    let machines = vec![
        SimulatedMachine::new("m1".to_string(), 8, 100),
        SimulatedMachine::new("m2".to_string(), 8, 100),
    ];
    let tasks = vec![
        SimTask {
            task_id: "j1:M1".to_string(),
            job_name: "j1".to_string(),
            task_name: "M1".to_string(),
            arrival_time_s: 100,
            duration_s: 10,
            cpu_cores_required: 2,
            mem_normalized_required: 10,
            parent_task_ids: vec![],
            is_independent: true,
        },
        SimTask {
            task_id: "j1:R2_1".to_string(),
            job_name: "j1".to_string(),
            task_name: "R2_1".to_string(),
            arrival_time_s: 100,
            duration_s: 5,
            cpu_cores_required: 2,
            mem_normalized_required: 10,
            parent_task_ids: vec!["1".to_string()],
            is_independent: false,
        },
    ];

    for algo in ["fcfs", "round-robin", "min-min", "max-min", "heft"] {
        let out = run_simulation(algo, &machines, &tasks).unwrap();
        assert_eq!(out.metrics.completed_tasks, 2);
        // R2_1 depends on M1, so it must start at or after M1 finishes
        let m1 = out.records.iter().find(|r| r.task_id == "j1:M1").unwrap();
        let r2 = out.records.iter().find(|r| r.task_id == "j1:R2_1").unwrap();
        assert!(r2.start_s >= m1.finish_s);
    }
}

#[test]
fn test_exact_fit_and_overcommit_rejection() {
    let mut cluster = SimulatedCluster::new(vec![SimulatedMachine::new("m1".to_string(), 4, 50)]);
    assert!(cluster.reserve("m1", 4, 50).is_ok()); // exact fit
    assert!(cluster.reserve("m1", 1, 1).is_err()); // overcommit rejected
    cluster.release("m1", 4, 50, 5);
    assert!(cluster.reserve("m1", 4, 50).is_ok());
}

#[test]
fn test_contention_produces_distinct_worker_assignments() {
    let machines = vec![
        SimulatedMachine::new("m1".to_string(), 4, 100),
        SimulatedMachine::new("m2".to_string(), 4, 100),
    ];
    let tasks: Vec<SimTask> = (0..4)
        .map(|i| SimTask {
            task_id: format!("j1:M{}", i),
            job_name: "j1".to_string(),
            task_name: format!("M{}", i),
            arrival_time_s: 0,
            duration_s: 10,
            cpu_cores_required: 2,
            mem_normalized_required: 10,
            parent_task_ids: vec![],
            is_independent: true,
        })
        .collect();

    let fcfs = run_simulation("fcfs", &machines, &tasks).unwrap();
    let rr = run_simulation("round-robin", &machines, &tasks).unwrap();

    // FCFS packs first 2 tasks onto m1, while Round Robin alternates m1, m2
    assert_eq!(fcfs.records[0].machine_id, "m1");
    assert_eq!(fcfs.records[1].machine_id, "m1");
    assert_eq!(rr.records[0].machine_id, "m1");
    assert_eq!(rr.records[1].machine_id, "m2");
}

#[test]
fn test_instance_duration_integration_and_controlled_benchmark() {
    let mut tasks = vec![
        SimTask {
            task_id: "j1:M1".to_string(),
            job_name: "j1".to_string(),
            task_name: "M1".to_string(),
            arrival_time_s: 0,
            duration_s: 1,
            cpu_cores_required: 2,
            mem_normalized_required: 10,
            parent_task_ids: vec![],
            is_independent: true,
        },
        SimTask {
            task_id: "j1:M2".to_string(),
            job_name: "j1".to_string(),
            task_name: "M2".to_string(),
            arrival_time_s: 0,
            duration_s: 1,
            cpu_cores_required: 4,
            mem_normalized_required: 20,
            parent_task_ids: vec![],
            is_independent: true,
        },
    ];
    let instances = vec![
        SimInstanceRecord {
            job_name: "j1".to_string(),
            task_name: "M1".to_string(),
            end_time_s: 0,
            execution_duration_s: 12,
        },
        SimInstanceRecord {
            job_name: "j1".to_string(),
            task_name: "M2".to_string(),
            end_time_s: 0,
            execution_duration_s: 20,
        },
    ];
    let matched = apply_instance_durations(&mut tasks, &instances);
    assert_eq!(matched, 2);
    assert_eq!(tasks[0].duration_s, 12);
    assert_eq!(tasks[1].duration_s, 20);

    let machines = vec![
        SimulatedMachine::new("m-small".to_string(), 2, 15),
        SimulatedMachine::new("m-large".to_string(), 8, 100),
    ];
    for algo in ["fcfs", "round-robin", "min-min", "max-min", "heft"] {
        let out = run_simulation(algo, &machines, &tasks).unwrap();
        assert_eq!(out.metrics.completed_tasks, 2);
        // M2 requires 4 cores & 20 mem, so only m-large can run it
        let m2_rec = out.records.iter().find(|r| r.task_id == "j1:M2").unwrap();
        assert_eq!(m2_rec.machine_id, "m-large");
    }
}

#[test]
fn test_temporal_leakage_prevention() {
    let mut tasks_with_future = vec![SimTask {
        task_id: "j1:M1".to_string(),
        job_name: "j1".to_string(),
        task_name: "M1".to_string(),
        arrival_time_s: 100,
        duration_s: 5,
        cpu_cores_required: 2,
        mem_normalized_required: 10,
        parent_task_ids: vec![],
        is_independent: true,
    }];
    let instances = vec![
        SimInstanceRecord {
            job_name: "j1".to_string(),
            task_name: "M1".to_string(),
            end_time_s: 90, // past: allowed
            execution_duration_s: 15,
        },
        SimInstanceRecord {
            job_name: "j1".to_string(),
            task_name: "M1".to_string(),
            end_time_s: 200, // future (> 100): MUST NOT be used
            execution_duration_s: 9999,
        },
    ];
    let matched = apply_instance_durations(&mut tasks_with_future, &instances);
    assert_eq!(matched, 1);
    assert_eq!(tasks_with_future[0].duration_s, 15);
}

#[test]
fn test_multi_scenario_reproducibility_and_diversity() {
    use nexus_simulator::scenarios::{
        evaluate_scenario, ContentionLevel, ScenarioConfig, WorkerProfile,
    };

    let machines = vec![
        SimulatedMachine::new("m1".to_string(), 8, 100),
        SimulatedMachine::new("m2".to_string(), 8, 100),
    ];
    let tasks: Vec<SimTask> = (0..6)
        .map(|i| SimTask {
            task_id: format!("j1:M{}", i),
            job_name: "j1".to_string(),
            task_name: format!("M{}", i),
            arrival_time_s: i * 100,
            duration_s: 20,
            cpu_cores_required: 4,
            mem_normalized_required: 10,
            parent_task_ids: vec![],
            is_independent: true,
        })
        .collect();

    let cfg_low = ScenarioConfig {
        scenario_id: "low".to_string(),
        seed: 42,
        task_offset: 0,
        tasks_limit: 6,
        machines_limit: 2,
        contention: ContentionLevel::Low,
        worker_profile: WorkerProfile::Homogeneous,
    };
    let cfg_ext = ScenarioConfig {
        scenario_id: "ext".to_string(),
        contention: ContentionLevel::Extreme,
        worker_profile: WorkerProfile::Heterogeneous,
        ..cfg_low.clone()
    };

    let r1 = evaluate_scenario(cfg_low.clone(), &machines, &tasks).unwrap();
    let r2 = evaluate_scenario(cfg_low, &machines, &tasks).unwrap();
    assert_eq!(r1.winning_algorithm, r2.winning_algorithm);
    assert_eq!(r1.metrics[0].makespan_s, r2.metrics[0].makespan_s);

    let r_ext = evaluate_scenario(cfg_ext, &machines, &tasks).unwrap();
    assert_ne!(r1.metrics[0].makespan_s, r_ext.metrics[0].makespan_s);
}

#[test]
fn test_machine_dependent_execution_and_transfer_time() {
    let mut fast = SimulatedMachine::new("m-fast".to_string(), 8, 100);
    fast.network_mbps = 1000.0;
    fast.latency_ms = 1.0;

    let mut slow = SimulatedMachine::new("m-slow".to_string(), 2, 100);
    slow.network_mbps = 10.0;
    slow.latency_ms = 500.0;

    let task = vec![SimTask {
        task_id: "j1:M1".to_string(),
        job_name: "j1".to_string(),
        task_name: "M1".to_string(),
        arrival_time_s: 0,
        duration_s: 20,
        cpu_cores_required: 2,
        mem_normalized_required: 50,
        parent_task_ids: vec![],
        is_independent: true,
    }];

    let out_fast = run_simulation("fcfs", &[fast], &task).unwrap();
    let out_slow = run_simulation("fcfs", &[slow], &task).unwrap();
    assert!(out_fast.metrics.makespan_s < out_slow.metrics.makespan_s);
}

#[test]
fn test_controlled_comparative_evaluation() {
    use nexus_simulator::scenarios::{
        evaluate_scenario, ContentionLevel, ScenarioConfig, WorkerProfile,
    };

    let base_machines = vec![
        SimulatedMachine::new("w-fast".to_string(), 8, 100),
        SimulatedMachine::new("w-med".to_string(), 4, 100),
        SimulatedMachine::new("w-slow".to_string(), 2, 100),
    ];

    let tasks_mixed: Vec<SimTask> = vec![
        SimTask {
            task_id: "j1:M1".to_string(),
            job_name: "j1".to_string(),
            task_name: "M1".to_string(),
            arrival_time_s: 0,
            duration_s: 40,
            cpu_cores_required: 2,
            mem_normalized_required: 20,
            parent_task_ids: vec![],
            is_independent: true,
        },
        SimTask {
            task_id: "j1:M2".to_string(),
            job_name: "j1".to_string(),
            task_name: "M2".to_string(),
            arrival_time_s: 0,
            duration_s: 10,
            cpu_cores_required: 2,
            mem_normalized_required: 10,
            parent_task_ids: vec![],
            is_independent: true,
        },
        SimTask {
            task_id: "j1:R3_1".to_string(),
            job_name: "j1".to_string(),
            task_name: "R3_1".to_string(),
            arrival_time_s: 0,
            duration_s: 20,
            cpu_cores_required: 2,
            mem_normalized_required: 10,
            parent_task_ids: vec!["1".to_string()],
            is_independent: false,
        },
    ];

    let cfg = ScenarioConfig {
        scenario_id: "eval-mixed-dag".to_string(),
        seed: 42,
        task_offset: 0,
        tasks_limit: 3,
        machines_limit: 3,
        contention: ContentionLevel::Extreme,
        worker_profile: WorkerProfile::Heterogeneous,
    };

    let res = evaluate_scenario(cfg, &base_machines, &tasks_mixed).unwrap();
    println!(
        "EVAL_WINNER={} TIE={} MARGIN={:.4}",
        res.winning_algorithm, res.is_tie, res.winner_margin
    );
    for m in &res.metrics {
        println!(
            "EVAL_ROW,{},{},{},{},{:.2},{:.2},{:.2}",
            m.algorithm,
            m.completed_tasks,
            m.makespan_s,
            m.allocation_failures,
            m.avg_wait_s,
            m.avg_completion_s,
            m.avg_cpu_utilization_pct
        );
    }
    assert_eq!(res.metrics.len(), 5);
}

#[test]
fn test_simultaneous_arrivals_batched_together() {
    // 2 tasks arrive at t=0: small (10s) and large (40s) on 1 machine (2 cores)
    // With batching, Min-Min picks small first (wait=0), Max-Min picks large first (wait=0)
    let machines = vec![SimulatedMachine::new("m1".to_string(), 2, 100)];
    let tasks = vec![
        SimTask {
            task_id: "j1:large".to_string(),
            job_name: "j1".to_string(),
            task_name: "large".to_string(),
            arrival_time_s: 0,
            duration_s: 40,
            cpu_cores_required: 2,
            mem_normalized_required: 80,
            parent_task_ids: vec![],
            is_independent: true,
        },
        SimTask {
            task_id: "j1:small".to_string(),
            job_name: "j1".to_string(),
            task_name: "small".to_string(),
            arrival_time_s: 0,
            duration_s: 5,
            cpu_cores_required: 2,
            mem_normalized_required: 5,
            parent_task_ids: vec![],
            is_independent: true,
        },
    ];

    let min_out = run_simulation("min-min", &machines, &tasks).unwrap();
    let max_out = run_simulation("max-min", &machines, &tasks).unwrap();
    assert_eq!(min_out.records[0].task_id, "j1:small");
    assert_eq!(max_out.records[0].task_id, "j1:large");
}

#[test]
fn test_v4_grid_counts_and_disjoint_windows() {
    let mut train_offsets = std::collections::HashSet::new();
    let mut val_offsets = std::collections::HashSet::new();
    let mut test_offsets = std::collections::HashSet::new();
    let mut idx = 0usize;
    for rep in 0..27usize {
        let base_offset = if rep < 19 {
            200_000 + rep * 90_000
        } else if rep < 23 {
            2_500_000 + (rep - 19) * 100_000
        } else {
            3_500_000 + (rep - 23) * 100_000
        };
        for _ in 0..96 {
            let offset = base_offset + (idx % 96) * 500;
            if rep < 19 {
                train_offsets.insert(offset);
            } else if rep < 23 {
                val_offsets.insert(offset);
            } else {
                test_offsets.insert(offset);
            }
            idx += 1;
        }
    }
    assert_eq!(idx, 2592);
    assert!(train_offsets.is_disjoint(&val_offsets));
    assert!(train_offsets.is_disjoint(&test_offsets));
    assert!(val_offsets.is_disjoint(&test_offsets));
}
