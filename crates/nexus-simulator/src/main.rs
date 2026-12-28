use std::path::PathBuf;

use clap::Parser;
use nexus_simulator::engine::run_simulation;
use nexus_simulator::scenarios::{
    evaluate_scenario, save_master_manifest, ContentionLevel, ScenarioConfig, WorkerProfile,
};
use nexus_simulator::workload::{
    apply_instance_durations, load_instances_bounded, load_machines_bounded, load_tasks_bounded,
    load_tasks_window,
};
use serde::Serialize;

#[derive(Parser, Debug)]
#[command(
    name = "nexus-sim",
    about = "NEXUS Phase 5.1B Offline Trace Replay Simulator"
)]
struct Args {
    #[arg(
        long,
        default_value = r"D:\nexus\datasets\external\alibaba_2018\processed"
    )]
    processed_dir: PathBuf,

    #[arg(
        long,
        default_value = r"D:\nexus\datasets\external\alibaba_2018\simulation"
    )]
    out_dir: PathBuf,

    #[arg(long, default_value_t = 20)]
    machines_limit: usize,

    #[arg(long, default_value_t = 200)]
    tasks_limit: usize,

    #[arg(long, default_value_t = 42)]
    seed: u64,

    /// Run multi-scenario benchmark suite
    #[arg(long, default_value_t = false)]
    multi_scenario: bool,

    /// Number of scenarios to generate in multi-scenario mode
    #[arg(long, default_value_t = 8)]
    scenario_count: usize,

    /// Run dense contention grid (workers: 2,4,8 x tasks: 200,350,500 x 4 contention x 2 profiles)
    #[arg(long, default_value_t = false)]
    dense_grid: bool,

    /// Run NEXUS v3 realistic worker profiles (4,8,16 cores) + burst arrival scales (0.01..0.0)
    #[arg(long, default_value_t = false)]
    nexus_v3: bool,

    /// Base task offset for nexus_v3 (use >= 100000 for disjoint holdout)
    #[arg(long, default_value_t = 0)]
    offset_base: usize,

    /// Number of repetitions in nexus_v3 mode
    #[arg(long, default_value_t = 6)]
    v3_reps: usize,

    /// Subdirectory under out_dir for nexus_v3 output
    #[arg(long, default_value = "scenarios_v3")]
    v3_subdir: String,

    /// Run NEXUS v4 large-scale 2592-scenario generator into scenarios_v4
    #[arg(long, default_value_t = false)]
    nexus_v4: bool,
}

#[derive(Serialize)]
struct SimConfig {
    simulation_version: &'static str,
    machines_limit: usize,
    tasks_limit: usize,
    seed: u64,
    algorithms: Vec<&'static str>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    std::fs::create_dir_all(&args.out_dir)?;

    let machines = load_machines_bounded(
        &args.processed_dir.join("machines.parquet"),
        args.machines_limit,
    )?;
    let tasks = load_tasks_bounded(&args.processed_dir.join("tasks.parquet"), args.tasks_limit)?;

    let instances_path = args.processed_dir.join("instances.parquet");
    if args.nexus_v4 {
        use nexus_simulator::cluster::SimulatedMachine;
        let scenarios_dir = args.out_dir.join("scenarios_v4");
        let worker_counts = [2usize, 4, 8, 12];
        let task_counts = [150usize, 300, 500];
        let burst_scales = [
            ("low", ContentionLevel::Low, 0.01_f64),
            ("medium", ContentionLevel::Medium, 0.002_f64),
            ("high", ContentionLevel::High, 0.0005_f64),
            ("extreme", ContentionLevel::Extreme, 0.0_f64),
        ];
        let profiles = [WorkerProfile::Homogeneous, WorkerProfile::Heterogeneous];
        let core_tiers = [4u32, 8, 16];
        let net_tiers = [(1000.0_f64, 2.0_f64), (250.0, 10.0), (50.0, 25.0)];

        let mut results = Vec::with_capacity(2592);
        let mut idx = 0usize;
        for rep in 0..27usize {
            let base_offset = if rep < 19 {
                200_000 + rep * 90_000
            } else if rep < 23 {
                2_500_000 + (rep - 19) * 100_000
            } else {
                3_500_000 + (rep - 23) * 100_000
            };
            for &m_lim in &worker_counts {
                for &t_lim in &task_counts {
                    for &(b_name, level, scale) in &burst_scales {
                        for &prof in &profiles {
                            let offset = base_offset + (idx % 96) * 500;
                            let mut sc_machines = Vec::with_capacity(m_lim);
                            for w_i in 0..m_lim {
                                let cores = if prof == WorkerProfile::Homogeneous {
                                    8
                                } else {
                                    core_tiers[(w_i + idx) % core_tiers.len()]
                                };
                                let mut m = SimulatedMachine::new(
                                    format!("nexus-w{}", w_i + 1),
                                    cores,
                                    100,
                                );
                                if prof == WorkerProfile::Heterogeneous {
                                    let (mbps, lat) = net_tiers[(w_i + idx) % net_tiers.len()];
                                    m.network_mbps = mbps;
                                    m.latency_ms = lat;
                                }
                                sc_machines.push(m);
                            }

                            let mut win_tasks = load_tasks_window(
                                &args.processed_dir.join("tasks.parquet"),
                                offset,
                                t_lim,
                            )?;
                            if instances_path.exists() {
                                let instances = load_instances_bounded(&instances_path, t_lim * 3)?;
                                apply_instance_durations(&mut win_tasks, &instances);
                            }
                            let min_arr = win_tasks
                                .iter()
                                .map(|t| t.arrival_time_s)
                                .min()
                                .unwrap_or(0);
                            for t in &mut win_tasks {
                                t.arrival_time_s = min_arr
                                    + (((t.arrival_time_s - min_arr) as f64) * scale) as i64;
                            }

                            let mut cfg = ScenarioConfig {
                                scenario_id: format!(
                                    "v4-{:04}-w{}-t{}-{}-{:?}",
                                    idx, m_lim, t_lim, b_name, prof
                                )
                                .to_lowercase(),
                                seed: args.seed + idx as u64,
                                task_offset: offset,
                                tasks_limit: win_tasks.len(),
                                machines_limit: sc_machines.len(),
                                contention: ContentionLevel::Low,
                                worker_profile: WorkerProfile::Homogeneous,
                            };
                            let mut res = evaluate_scenario(cfg.clone(), &sc_machines, &win_tasks)?;
                            cfg.contention = level;
                            cfg.worker_profile = prof;
                            res.config = cfg;
                            results.push(res);
                            idx += 1;
                        }
                    }
                }
            }
        }
        save_master_manifest(&scenarios_dir, &results)?;
        println!(
            "NEXUS v4 ({} scenarios) saved to {}",
            results.len(),
            scenarios_dir
                .join("master_scenario_manifest.json")
                .display()
        );
        return Ok(());
    }
    if args.nexus_v3 {
        use nexus_simulator::cluster::SimulatedMachine;
        let scenarios_dir = args.out_dir.join(&args.v3_subdir);
        let worker_counts = [2usize, 4, 8];
        let task_counts = [200usize, 350, 500];
        let burst_scales = [
            ("low", ContentionLevel::Low, 0.01_f64),
            ("medium", ContentionLevel::Medium, 0.002_f64),
            ("high", ContentionLevel::High, 0.0005_f64),
            ("extreme", ContentionLevel::Extreme, 0.0_f64),
        ];
        let profiles = [WorkerProfile::Homogeneous, WorkerProfile::Heterogeneous];
        let core_tiers = [4u32, 8, 16];
        let net_tiers = [(1000.0_f64, 2.0_f64), (250.0, 10.0), (50.0, 25.0)];

        let mut results = Vec::new();
        let mut idx = 0usize;
        for rep in 0..args.v3_reps {
            for &m_lim in &worker_counts {
                for &t_lim in &task_counts {
                    for &(b_name, level, scale) in &burst_scales {
                        for &prof in &profiles {
                            let offset = args.offset_base + ((rep * 1000 + idx * 37) % 50_000);
                            let mut sc_machines = Vec::with_capacity(m_lim);
                            for w_i in 0..m_lim {
                                let cores = if prof == WorkerProfile::Homogeneous {
                                    8
                                } else {
                                    core_tiers[(w_i + idx) % core_tiers.len()]
                                };
                                let mut m = SimulatedMachine::new(
                                    format!("nexus-w{}", w_i + 1),
                                    cores,
                                    100,
                                );
                                if prof == WorkerProfile::Heterogeneous {
                                    let (mbps, lat) = net_tiers[(w_i + idx) % net_tiers.len()];
                                    m.network_mbps = mbps;
                                    m.latency_ms = lat;
                                }
                                sc_machines.push(m);
                            }

                            let mut win_tasks = load_tasks_window(
                                &args.processed_dir.join("tasks.parquet"),
                                offset,
                                t_lim,
                            )?;
                            if instances_path.exists() {
                                let instances = load_instances_bounded(&instances_path, t_lim * 3)?;
                                apply_instance_durations(&mut win_tasks, &instances);
                            }
                            let min_arr = win_tasks
                                .iter()
                                .map(|t| t.arrival_time_s)
                                .min()
                                .unwrap_or(0);
                            for t in &mut win_tasks {
                                t.arrival_time_s = min_arr
                                    + (((t.arrival_time_s - min_arr) as f64) * scale) as i64;
                            }

                            // Pass Low + Homogeneous to evaluate_scenario so it preserves our exact
                            // sc_machines and compressed win_tasks without double-scaling
                            let mut cfg = ScenarioConfig {
                                scenario_id: format!(
                                    "v3-{:04}-w{}-t{}-{}-{:?}",
                                    idx, m_lim, t_lim, b_name, prof
                                )
                                .to_lowercase(),
                                seed: args.seed + idx as u64,
                                task_offset: offset,
                                tasks_limit: win_tasks.len(),
                                machines_limit: sc_machines.len(),
                                contention: ContentionLevel::Low,
                                worker_profile: WorkerProfile::Homogeneous,
                            };
                            let mut res = evaluate_scenario(cfg.clone(), &sc_machines, &win_tasks)?;
                            cfg.contention = level;
                            cfg.worker_profile = prof;
                            res.config = cfg;
                            results.push(res);
                            idx += 1;
                        }
                    }
                }
            }
        }
        save_master_manifest(&scenarios_dir, &results)?;
        println!(
            "NEXUS v3 ({} scenarios) saved to {}",
            results.len(),
            scenarios_dir
                .join("master_scenario_manifest.json")
                .display()
        );
        return Ok(());
    }
    if args.dense_grid {
        let scenarios_dir = args.out_dir.join("scenarios_v2");
        let worker_counts = [2usize, 4, 8];
        let task_counts = [200usize, 350, 500];
        let levels = [
            ContentionLevel::Low,
            ContentionLevel::Medium,
            ContentionLevel::High,
            ContentionLevel::Extreme,
        ];
        let profiles = [WorkerProfile::Homogeneous, WorkerProfile::Heterogeneous];
        let mut results = Vec::new();
        let mut idx = 0usize;

        for rep in 0..6usize {
            for &m_lim in &worker_counts {
                for &t_lim in &task_counts {
                    for &level in &levels {
                        for &prof in &profiles {
                            let offset = (rep * 1000 + idx * 37) % 50_000;
                            let sc_machines = load_machines_bounded(
                                &args.processed_dir.join("machines.parquet"),
                                m_lim,
                            )?;
                            let mut win_tasks = load_tasks_window(
                                &args.processed_dir.join("tasks.parquet"),
                                offset,
                                t_lim,
                            )?;
                            if instances_path.exists() {
                                let instances = load_instances_bounded(&instances_path, t_lim * 3)?;
                                apply_instance_durations(&mut win_tasks, &instances);
                            }
                            let cfg = ScenarioConfig {
                                scenario_id: format!(
                                    "dense-{:04}-w{}-t{}-{:?}-{:?}",
                                    idx, m_lim, t_lim, level, prof
                                )
                                .to_lowercase(),
                                seed: args.seed + idx as u64,
                                task_offset: offset,
                                tasks_limit: win_tasks.len(),
                                machines_limit: sc_machines.len(),
                                contention: level,
                                worker_profile: prof,
                            };
                            results.push(evaluate_scenario(cfg, &sc_machines, &win_tasks)?);
                            idx += 1;
                        }
                    }
                }
            }
        }
        save_master_manifest(&scenarios_dir, &results)?;
        println!(
            "Dense grid ({} scenarios) saved to {}",
            results.len(),
            scenarios_dir
                .join("master_scenario_manifest.json")
                .display()
        );
        return Ok(());
    }
    if args.multi_scenario {
        let scenarios_dir = args.out_dir.join("scenarios");
        let levels = [
            ContentionLevel::Low,
            ContentionLevel::Medium,
            ContentionLevel::High,
            ContentionLevel::Extreme,
        ];
        let profiles = [WorkerProfile::Homogeneous, WorkerProfile::Heterogeneous];
        let mut results = Vec::with_capacity(args.scenario_count);
        for idx in 0..args.scenario_count {
            let level = levels[idx % levels.len()];
            let prof = profiles[(idx / levels.len()) % profiles.len()];
            let m_lim = (args.machines_limit / 2).max(4) + ((idx * 3) % args.machines_limit.max(1));
            let t_lim = (args.tasks_limit / 2).max(20) + ((idx * 17) % args.tasks_limit.max(1));
            let offset = (idx * 50) % 50_000;

            let sc_machines =
                load_machines_bounded(&args.processed_dir.join("machines.parquet"), m_lim)?;
            let mut win_tasks =
                load_tasks_window(&args.processed_dir.join("tasks.parquet"), offset, t_lim)?;
            if instances_path.exists() {
                let instances = load_instances_bounded(&instances_path, t_lim * 5)?;
                apply_instance_durations(&mut win_tasks, &instances);
            }
            let cfg = ScenarioConfig {
                scenario_id: format!("sc-{:04}-{:?}-{:?}", idx, level, prof).to_lowercase(),
                seed: args.seed + idx as u64,
                task_offset: offset,
                tasks_limit: win_tasks.len(),
                machines_limit: sc_machines.len(),
                contention: level,
                worker_profile: prof,
            };
            let res = evaluate_scenario(cfg, &sc_machines, &win_tasks)?;
            results.push(res);
        }
        save_master_manifest(&scenarios_dir, &results)?;
        println!(
            "Multi-scenario manifest saved to {}",
            scenarios_dir
                .join("master_scenario_manifest.json")
                .display()
        );
        return Ok(());
    }

    let algos = vec!["fcfs", "round-robin", "min-min", "max-min", "heft"];
    let config = SimConfig {
        simulation_version: "5.1B-1.0.0",
        machines_limit: machines.len(),
        tasks_limit: tasks.len(),
        seed: args.seed,
        algorithms: algos.clone(),
    };
    std::fs::write(
        args.out_dir.join("simulation_config.json"),
        serde_json::to_string_pretty(&config)?,
    )?;

    let mut summaries = Vec::new();
    let mut comp_csv = String::from("algorithm,total_tasks,completed_tasks,unschedulable_tasks,allocation_failures,makespan_s,avg_wait_s,avg_completion_s,throughput_tasks_per_s,avg_cpu_utilization_pct\n");
    let mut exec_csv =
        String::from("algorithm,task_id,machine_id,arrival_s,start_s,finish_s,wait_s,duration_s\n");
    let mut util_csv = String::from("algorithm,machine_id,busy_cpu_seconds,cpu_cores\n");

    for algo in &algos {
        let outcome = run_simulation(algo, &machines, &tasks)?;
        let m = &outcome.metrics;
        comp_csv.push_str(&format!(
            "{},{},{},{},{},{},{:.2},{:.2},{:.4},{:.2}\n",
            m.algorithm,
            m.total_tasks,
            m.completed_tasks,
            m.unschedulable_tasks,
            m.allocation_failures,
            m.makespan_s,
            m.avg_wait_s,
            m.avg_completion_s,
            m.throughput_tasks_per_s,
            m.avg_cpu_utilization_pct
        ));
        for r in &outcome.records {
            exec_csv.push_str(&format!(
                "{},{},{},{},{},{},{},{}\n",
                r.algorithm,
                r.task_id,
                r.machine_id,
                r.arrival_s,
                r.start_s,
                r.finish_s,
                r.wait_s,
                r.duration_s
            ));
        }
        for (mid, busy, cores) in &outcome.worker_busy_seconds {
            util_csv.push_str(&format!("{},{},{:.2},{}\n", algo, mid, busy, cores));
        }
        summaries.push(outcome.metrics);
    }

    std::fs::write(
        args.out_dir.join("replay_summary.json"),
        serde_json::to_string_pretty(&summaries)?,
    )?;
    std::fs::write(args.out_dir.join("algorithm_comparison.csv"), &comp_csv)?;
    std::fs::write(args.out_dir.join("task_execution_records.csv"), &exec_csv)?;
    std::fs::write(args.out_dir.join("worker_utilization.csv"), &util_csv)?;

    let report = format!(
        "# NEXUS Phase 5.1B Offline Trace Replay Report\n\n- Machines: {}\n- Tasks: {}\n- Seed: {}\n\n```csv\n{}```\n",
        machines.len(), tasks.len(), args.seed, comp_csv
    );
    std::fs::write(args.out_dir.join("simulation_report.md"), report)?;

    println!(
        "Simulation complete! Results saved to {}",
        args.out_dir.display()
    );
    println!("{}", comp_csv);
    Ok(())
}
