use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use nexus_master::assignment_manager::AssignmentManager;
use nexus_master::job::JobSubmission;
use nexus_master::job_manager::JobManager;
use nexus_master::registry::WorkerRegistry;
use nexus_master::result_server::run_result_server_with_registry;
use nexus_master::server::NexusControlService;
use nexus_master::transfer_server::run_transfer_server;
use nexus_master::workload_registry::WorkloadRegistry;
use nexus_proto::v1::nexus_control_server::NexusControlServer;
use nexus_transfer::protocol::DEFAULT_CHUNK_SIZE;
use tokio::io::{AsyncBufReadExt, BufReader};
use tonic::transport::Server;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "nexus-master",
    about = "NEXUS Distributed Computing Master Node"
)]
struct Args {
    /// IP address to bind the gRPC server to
    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    /// Port to listen on
    #[arg(long, default_value_t = 50051)]
    port: u16,

    /// Seconds without a heartbeat before marking a worker OFFLINE
    #[arg(long, default_value_t = 10)]
    heartbeat_timeout_secs: u64,

    /// Expected heartbeat interval in seconds (communicated to workers)
    #[arg(long, default_value_t = 3)]
    heartbeat_interval_secs: u64,

    /// Terminal status table refresh interval in seconds
    #[arg(long, default_value_t = 5)]
    display_interval_secs: u64,

    /// TCP port for chunked workload file transfer
    #[arg(long, default_value_t = 50052)]
    transfer_port: u16,

    /// Directory containing workload packages
    #[arg(long, default_value = "workloads")]
    workloads_dir: String,

    /// TCP port for worker result uploads
    #[arg(long, default_value_t = 50053)]
    result_port: u16,

    /// Directory for master job results and logs
    #[arg(long, default_value = "nexus_master_data")]
    master_data_dir: String,

    /// Scheduling algorithm: fcfs, round-robin, min-min, max-min, heft
    #[arg(long, default_value = "fcfs")]
    scheduler: String,

    /// Enable AI ONNX meta-scheduler for dynamic algorithm selection
    #[arg(long, default_value_t = false)]
    ai_meta_scheduler: bool,

    /// Path to ONNX meta-scheduler model
    #[arg(
        long,
        default_value = "tools/training_lab/deployment_v4/meta_scheduler_v4.onnx"
    )]
    onnx_model: String,

    /// Path to ONNX feature scaler JSON
    #[arg(long, default_value = "tools/training_lab/deployment_v4/scaler.json")]
    onnx_scaler: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    let db_repo = match nexus_db::NexusRepository::connect_from_env().await {
        Ok(Some(repo)) => {
            if let Err(e) = repo.run_migrations().await {
                warn!("PostgreSQL migrations failed: {}", e);
                None
            } else {
                match repo.recover_interrupted_jobs().await {
                    Ok(recovered) if !recovered.is_empty() => {
                        info!(
                            count = recovered.len(),
                            "Recovered interrupted jobs to QUEUED"
                        );
                    }
                    Ok(_) => {}
                    Err(e) => warn!("Failed to recover interrupted jobs: {}", e),
                }
                info!("PostgreSQL persistence enabled via NEXUS_DATABASE_URL");
                Some(repo)
            }
        }
        Ok(None) => {
            info!("NEXUS_DATABASE_URL not set; running in-memory mode");
            None
        }
        Err(e) => {
            warn!("PostgreSQL unavailable ({}); continuing in-memory mode", e);
            None
        }
    };
    let _ = &db_repo;
    let addr: SocketAddr = format!("{}:{}", args.host, args.port).parse()?;

    let registry = WorkerRegistry::new(args.heartbeat_interval_secs);
    let _scheduler = nexus_scheduler::algorithms::create_scheduler(&args.scheduler)?;
    let onnx_meta = if args.ai_meta_scheduler {
        match nexus_scheduler::onnx_meta::OnnxMetaScheduler::load(
            &args.onnx_model,
            &args.onnx_scaler,
        ) {
            Ok(m) => {
                info!(
                    "AI Meta-Scheduler loaded from '{}' (fallback: {})",
                    args.onnx_model, args.scheduler
                );
                Some(std::sync::Arc::new(m))
            }
            Err(e) => {
                warn!(
                    "AI Meta-Scheduler failed to load ({}); falling back to '{}'",
                    e, args.scheduler
                );
                None
            }
        }
    } else {
        info!(
            "Scheduler policy: {} (AI meta-scheduler disabled)",
            args.scheduler
        );
        None
    };
    let job_manager = JobManager::new();
    let assignment_manager = AssignmentManager::new();
    let workload_registry = WorkloadRegistry::new();

    match workload_registry
        .load_from_directory(&args.workloads_dir)
        .await
    {
        Ok(n) => info!(
            "Loaded {} workload package(s) from '{}'",
            n, args.workloads_dir
        ),
        Err(e) => warn!(
            "Failed to load workloads from '{}': {}",
            args.workloads_dir, e
        ),
    }

    // Background task: TCP file transfer server
    let transfer_addr: SocketAddr = format!("{}:{}", args.host, args.transfer_port).parse()?;
    let transfer_wl = workload_registry.clone();
    let transfer_jm = job_manager.clone();
    tokio::spawn(async move {
        if let Err(e) =
            run_transfer_server(transfer_addr, transfer_wl, transfer_jm, DEFAULT_CHUNK_SIZE).await
        {
            warn!("Transfer server exited: {}", e);
        }
    });

    // Background task: TCP result receiver server
    let result_addr: SocketAddr = format!("{}:{}", args.host, args.result_port).parse()?;
    let result_data_dir = std::path::PathBuf::from(&args.master_data_dir);
    let result_jm = job_manager.clone();
    let result_am = assignment_manager.clone();
    let result_registry = registry.clone();
    tokio::spawn(async move {
        if let Err(e) = run_result_server_with_registry(
            result_addr,
            result_data_dir,
            result_jm,
            result_am,
            Some(result_registry),
        )
        .await
        {
            warn!("Result server exited: {}", e);
        }
    });

    // Background task: detect heartbeat timeouts
    let timeout_registry = registry.clone();
    let timeout_assign = assignment_manager.clone();
    let timeout_jobs = job_manager.clone();
    let timeout_duration = Duration::from_secs(args.heartbeat_timeout_secs);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        loop {
            interval.tick().await;
            let timed_out = timeout_registry.check_timeouts(timeout_duration).await;
            for worker_id in timed_out {
                warn!(worker_id = %worker_id, "Worker heartbeat timed out -> marked OFFLINE");
                let requeued = timeout_assign
                    .handle_worker_offline_with_registry(
                        &worker_id,
                        &timeout_jobs,
                        Some(&timeout_registry),
                    )
                    .await;
                for job_id in requeued {
                    warn!(job_id = %job_id, "Requeued job from offline worker '{}'", worker_id);
                }
            }
        }
    });

    // Background task: offer queued jobs to eligible ONLINE workers & check assignment timeouts
    let assign_registry = registry.clone();
    let assign_jobs = job_manager.clone();
    let assign_mgr = assignment_manager.clone();
    let assign_onnx = onnx_meta.clone();
    let fallback_algo = args.scheduler.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let offer_timeout = Duration::from_secs(10);
        let est = nexus_scheduler::estimator::RuntimeEstimator::new();
        loop {
            interval.tick().await;
            let expired = assign_mgr
                .check_assignment_timeouts_with_registry(&assign_jobs, Some(&assign_registry))
                .await;
            for job_id in expired {
                warn!(job_id = %job_id, "Job assignment/offer timed out -> requeued");
            }

            if let Some(job) = assign_jobs.pop_next_queued().await {
                let mut chosen_algo = fallback_algo.clone();
                if let Some(ref meta) = assign_onnx {
                    let workers = assign_registry.list_workers().await;
                    let w_snaps: Vec<nexus_scheduler::types::WorkerSnapshot> = workers
                        .iter()
                        .map(|w| nexus_scheduler::types::WorkerSnapshot {
                            worker_id: w.worker_id.clone(),
                            online: w.status == nexus_master::registry::ConnectionStatus::Online,
                            draining: w.status
                                == nexus_master::registry::ConnectionStatus::Draining,
                            maintenance: w.status
                                == nexus_master::registry::ConnectionStatus::Maintenance,
                            os_name: w.os_name.clone(),
                            architecture: w.architecture.clone(),
                            docker_available: w.docker_available,
                            supported_runtimes: w.supported_runtimes.clone(),
                            cpu_cores: w.cpu_cores,
                            reserved_cpu_cores: w.reserved_cpu_cores,
                            available_ram_mb: w.available_memory_mb,
                            reserved_ram_mb: w.reserved_ram_mb,
                            cpu_usage_percent: w.cpu_usage_percent,
                            has_gpu: false,
                            network_mbps: w.measured_network_mbps.unwrap_or(0.0),
                            latency_ms: 1.0,
                            queue_wait_ms: 0.0,
                            cached_workloads: vec![],
                        })
                        .collect();
                    let j_reqs = vec![nexus_scheduler::types::JobRequest {
                        job_id: job.job_id.clone(),
                        workload_id: job.workload_id.clone(),
                        priority: job.priority,
                        cpu_cores_required: job.cpu_cores_required,
                        ram_mb_required: job.ram_mb_required,
                        gpu_required: false,
                        required_os: None,
                        required_arch: None,
                        required_runtime: None,
                        input_size_bytes: 0,
                        deadline_ms: None,
                    }];
                    let feats = nexus_scheduler::features::build_runtime_features(
                        &w_snaps,
                        &j_reqs,
                        &est,
                        if job.parent_job_ids.is_empty() {
                            0.0
                        } else {
                            1.0
                        },
                        0.0,
                    );
                    match meta.select_algorithm(&feats) {
                        Ok((algo, scores)) => {
                            info!(
                                job_id = %job.job_id,
                                selected_algo = %algo,
                                scores = ?scores,
                                "AI Meta-Scheduler ONNX inference"
                            );
                            chosen_algo = algo.to_string();
                        }
                        Err(e) => warn!(
                            job_id = %job.job_id,
                            "AI Meta-Scheduler inference failed ({}); using fallback '{}'",
                            e, fallback_algo
                        ),
                    }
                }
                match assign_mgr
                    .offer_job_with_scheduler(
                        &job,
                        &assign_registry,
                        &assign_jobs,
                        offer_timeout,
                        &chosen_algo,
                    )
                    .await
                {
                    Ok(Some(assignment_id)) => {
                        info!(
                            job_id = %job.job_id,
                            assignment_id = %assignment_id,
                            "Offered job '{}' to eligible worker",
                            job.job_name
                        );
                    }
                    Ok(None) => {
                        // No eligible worker right now; job was requeued
                    }
                    Err(e) => {
                        warn!(job_id = %job.job_id, "Failed to offer job: {}", e);
                    }
                }
            }
        }
    });

    // Background task: display registered workers in terminal
    let display_registry = registry.clone();
    let display_interval = Duration::from_secs(args.display_interval_secs);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(display_interval);
        loop {
            interval.tick().await;
            let workers = display_registry.list_workers().await;
            if workers.is_empty() {
                info!("Worker Registry: [0 workers registered]");
            } else {
                println!(
                    "\n=== NEXUS WORKER REGISTRY ({} workers) ===",
                    workers.len()
                );
                println!(
                    "{:<18} {:<16} {:<10} {:<8} {:<12} {:<20}",
                    "WORKER_ID", "HOSTNAME", "STATUS", "CORES", "AVAIL_RAM", "LAST_HEARTBEAT"
                );
                for w in &workers {
                    println!(
                        "{:<18} {:<16} {:<10} {:<8} {:<12} {:<20}",
                        truncate(&w.worker_id, 17),
                        truncate(&w.hostname, 15),
                        w.status,
                        w.cpu_cores,
                        format!("{} MB", w.available_memory_mb),
                        w.last_heartbeat_utc.format("%H:%M:%S UTC")
                    );
                }
                println!("==================================================\n");
            }
        }
    });

    // Background task: interactive master terminal CLI for job management
    let cli_jobs = job_manager.clone();
    let cli_workers = registry.clone();
    let cli_data_dir = args.master_data_dir.clone();
    tokio::spawn(async move {
        print_cli_help();
        let stdin = BufReader::new(tokio::io::stdin());
        let mut lines = stdin.lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            handle_cli_command(trimmed, &cli_jobs, &cli_workers, &cli_data_dir).await;
        }
    });

    let service = NexusControlService::new(registry, job_manager, assignment_manager);

    info!("NEXUS Master starting gRPC server on {}", addr);
    info!(
        "Heartbeat interval: {}s | Offline timeout: {}s",
        args.heartbeat_interval_secs, args.heartbeat_timeout_secs
    );

    Server::builder()
        .add_service(NexusControlServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}

fn truncate(s: &str, max_len: usize) -> String {
    if s.len() <= max_len {
        s.to_string()
    } else {
        format!("{}...", &s[..max_len.saturating_sub(3)])
    }
}

fn print_cli_help() {
    println!("\nNEXUS Master CLI ready. Commands:");
    println!("  submit <name> [--workload <id>] [--priority <n>] [--cpu <cores>] [--ram <mb>] [--desc <text>]");
    println!("  jobs                  List all jobs");
    println!("  job <job_id>          Inspect a job");
    println!("  results <job_id>      View verified job results");
    println!("  logs <job_id>         View job stdout/stderr logs");
    println!("  cancel <job_id>       Cancel a job");
    println!("  workers               List registered workers & cluster summary");
    println!("  worker <id>           Inspect worker details");
    println!("  worker drain <id>     Put worker into DRAINING mode");
    println!("  worker resume <id>    Set worker back to ONLINE");
    println!("  worker maintenance <id> Put worker into MAINTENANCE mode");
    println!("  worker remove <id>    Remove worker from registry");
    println!("  help                  Show this help\n");
}

async fn handle_cli_command(
    line: &str,
    job_manager: &JobManager,
    registry: &WorkerRegistry,
    master_data_dir: &str,
) {
    let parts: Vec<&str> = line.split_whitespace().collect();
    let Some(cmd) = parts.first().copied() else {
        return;
    };

    match cmd {
        "help" => print_cli_help(),
        "workers" => {
            let workers = registry.list_workers().await;
            let summary = registry.cluster_summary().await;
            println!(
                "\n=== CLUSTER SUMMARY: {} total ({} ONLINE, {} OFFLINE, {} DRAINING, {} MAINT) | CPU: {}/{} cores free | RAM: {}/{} MB free ===",
                summary.total_workers,
                summary.online_workers,
                summary.offline_workers,
                summary.draining_workers,
                summary.maintenance_workers,
                summary.available_cpu_cores,
                summary.total_cpu_cores,
                summary.available_ram_mb,
                summary.total_ram_mb
            );
            if workers.is_empty() {
                println!("No workers registered.");
            } else {
                for w in &workers {
                    println!(
                        "{} | {} | {} | CPU {}/{} (res {}) | RAM {}/{} MB (res {}) | Docker: {}",
                        w.worker_id,
                        w.hostname,
                        w.status,
                        w.cpu_cores.saturating_sub(w.reserved_cpu_cores),
                        w.cpu_cores,
                        w.reserved_cpu_cores,
                        w.available_memory_mb.saturating_sub(w.reserved_ram_mb),
                        w.total_memory_mb,
                        w.reserved_ram_mb,
                        w.docker_available
                    );
                }
            }
            println!();
        }
        "worker" => {
            use nexus_master::registry::ConnectionStatus;
            match (parts.get(1).copied(), parts.get(2).copied()) {
                (Some("drain"), Some(id)) => {
                    match registry
                        .set_worker_status(id, ConnectionStatus::Draining)
                        .await
                    {
                        Ok(()) => println!("Worker '{}' set to DRAINING.", id),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                (Some("resume"), Some(id)) => {
                    match registry
                        .set_worker_status(id, ConnectionStatus::Online)
                        .await
                    {
                        Ok(()) => println!("Worker '{}' set to ONLINE.", id),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                (Some("maintenance"), Some(id)) => {
                    match registry
                        .set_worker_status(id, ConnectionStatus::Maintenance)
                        .await
                    {
                        Ok(()) => println!("Worker '{}' set to MAINTENANCE.", id),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                (Some("remove"), Some(id)) => match registry.remove_worker(id).await {
                    Ok(()) => println!("Worker '{}' removed.", id),
                    Err(e) => println!("Error: {}", e),
                },
                (Some(id), None) => match registry.get_worker(id).await {
                    Some(w) => println!("{:#?}", w),
                    None => println!("Worker '{}' not found.", id),
                },
                _ => println!("Usage: worker <id> | worker drain|resume|maintenance|remove <id>"),
            }
        }
        "worker" => {
            use nexus_master::registry::ConnectionStatus;
            match (parts.get(1).copied(), parts.get(2).copied()) {
                (Some("drain"), Some(id)) => {
                    match registry
                        .set_worker_status(id, ConnectionStatus::Draining)
                        .await
                    {
                        Ok(()) => println!("Worker '{}' set to DRAINING.", id),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                (Some("resume"), Some(id)) => {
                    match registry
                        .set_worker_status(id, ConnectionStatus::Online)
                        .await
                    {
                        Ok(()) => println!("Worker '{}' set to ONLINE.", id),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                (Some("maintenance"), Some(id)) => {
                    match registry
                        .set_worker_status(id, ConnectionStatus::Maintenance)
                        .await
                    {
                        Ok(()) => println!("Worker '{}' set to MAINTENANCE.", id),
                        Err(e) => println!("Error: {}", e),
                    }
                }
                (Some("remove"), Some(id)) => match registry.remove_worker(id).await {
                    Ok(()) => println!("Worker '{}' removed.", id),
                    Err(e) => println!("Error: {}", e),
                },
                (Some(id), None) => match registry.get_worker(id).await {
                    Some(w) => println!("{:#?}", w),
                    None => println!("Worker '{}' not found.", id),
                },
                _ => println!("Usage: worker <id> | worker drain|resume|maintenance|remove <id>"),
            }
        }
        "jobs" => {
            let jobs = job_manager.list_jobs().await;
            if jobs.is_empty() {
                println!("Job queue is empty.");
            } else {
                println!("\n=== NEXUS JOB QUEUE ({} jobs) ===", jobs.len());
                println!(
                    "{:<14} {:<18} {:<10} {:<8} {:<6} {:<10}",
                    "JOB_ID", "NAME", "STATUS", "PRIORITY", "CORES", "RAM_MB"
                );
                for j in &jobs {
                    println!(
                        "{:<14} {:<18} {:<10} {:<8} {:<6} {:<10}",
                        truncate(&j.job_id, 13),
                        truncate(&j.job_name, 17),
                        j.status,
                        j.priority,
                        j.cpu_cores_required,
                        j.ram_mb_required
                    );
                }
                println!("=========================================\n");
            }
        }
        "job" => {
            let Some(job_id) = parts.get(1) else {
                println!("Usage: job <job_id>");
                return;
            };
            match job_manager.get_job(job_id).await {
                Some(j) => println!("{:#?}", j),
                None => println!("Job '{}' not found.", job_id),
            }
        }
        "results" => {
            let Some(job_id) = parts.get(1) else {
                println!("Usage: results <job_id>");
                return;
            };
            let results_dir = std::path::Path::new(master_data_dir)
                .join("jobs")
                .join(job_id)
                .join("results");
            let manifest_path = results_dir.join("result_manifest.json");
            match tokio::fs::read_to_string(&manifest_path).await {
                Ok(raw) => {
                    if let Ok(m) =
                        serde_json::from_str::<nexus_transfer::protocol::ResultManifest>(&raw)
                    {
                        println!("\n=== JOB RESULTS: {} ===", m.job_id);
                        println!("Workload:        {}", m.workload_id);
                        println!("Worker:          {}", m.worker_id);
                        println!("Container ID:    {}", m.container_id);
                        println!("Exit Code:       {}", m.exit_code);
                        println!("Duration:        {} ms", m.execution_duration_ms);
                        println!("Output Files:    {}", m.output_files.len());
                        println!("Verified:        true (SHA-256 & size verified)");
                        println!("Storage Path:    {}", results_dir.display());
                        for f in &m.output_files {
                            println!(
                                "  - {} ({} bytes, sha256: {})",
                                f.relative_path, f.size_bytes, f.sha256
                            );
                        }
                        println!("====================================\n");
                    } else {
                        println!("{}", raw);
                    }
                }
                Err(_) => println!("No verified results found for job '{}'.", job_id),
            }
        }
        "logs" => {
            let Some(job_id) = parts.get(1) else {
                println!("Usage: logs <job_id>");
                return;
            };
            let logs_dir = std::path::Path::new(master_data_dir)
                .join("jobs")
                .join(job_id)
                .join("results")
                .join("logs");
            let stdout = tokio::fs::read_to_string(logs_dir.join("stdout.log"))
                .await
                .unwrap_or_else(|_| "<no stdout>".to_string());
            let stderr = tokio::fs::read_to_string(logs_dir.join("stderr.log"))
                .await
                .unwrap_or_else(|_| "<no stderr>".to_string());
            println!("\n--- STDOUT ({}) ---\n{}", job_id, stdout);
            println!("--- STDERR ({}) ---\n{}\n", job_id, stderr);
        }
        "cancel" => {
            let Some(job_id) = parts.get(1) else {
                println!("Usage: cancel <job_id>");
                return;
            };
            match job_manager.cancel_job(job_id).await {
                Ok(j) => println!("Job '{}' cancelled (status: {}).", j.job_id, j.status),
                Err(e) => println!("Error: {}", e),
            }
        }
        "submit" => {
            let Some(name) = parts.get(1) else {
                println!("Usage: submit <name> [--workload <id>] [--priority <n>] [--cpu <cores>] [--ram <mb>] [--desc <text>]");
                return;
            };
            let mut workload_id = "default-workload".to_string();
            let mut priority: u32 = 1;
            let mut cpu: u32 = 1;
            let mut ram: u64 = 512;
            let mut desc = String::new();

            let mut i = 2;
            while i < parts.len() {
                match parts[i] {
                    "--workload" if i + 1 < parts.len() => {
                        workload_id = parts[i + 1].to_string();
                        i += 2;
                    }
                    "--priority" if i + 1 < parts.len() => {
                        priority = parts[i + 1].parse().unwrap_or(1);
                        i += 2;
                    }
                    "--cpu" if i + 1 < parts.len() => {
                        cpu = parts[i + 1].parse().unwrap_or(1);
                        i += 2;
                    }
                    "--ram" if i + 1 < parts.len() => {
                        ram = parts[i + 1].parse().unwrap_or(512);
                        i += 2;
                    }
                    "--desc" if i + 1 < parts.len() => {
                        desc = parts[i + 1..].join(" ");
                        break;
                    }
                    _ => {
                        i += 1;
                    }
                }
            }

            let sub = JobSubmission {
                job_id: None,
                workload_id,
                job_name: (*name).to_string(),
                description: desc,
                priority,
                cpu_cores_required: cpu,
                ram_mb_required: ram,
                input_files: Vec::new(),
                ..Default::default()
            };

            match job_manager.submit_job(sub).await {
                Ok(j) => println!(
                    "Submitted job '{}' (id: {}, priority: {}, status: {})",
                    j.job_name, j.job_id, j.priority, j.status
                ),
                Err(e) => println!("Submission failed: {}", e),
            }
        }
        _ => println!("Unknown command '{}'. Type 'help' for commands.", cmd),
    }
}
