use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use nexus_container_runtime::docker::DockerRuntime;
use nexus_container_runtime::runtime::{ContainerSpec, WorkloadRuntime};
use nexus_proto::v1::master_job_directive::Directive;
use nexus_proto::v1::nexus_control_client::NexusControlClient;
use nexus_proto::v1::{
    Heartbeat, JobExecutionStatusUpdate, WorkerRegistration, WorkerStatus, WorkerSubscribeRequest,
};
use nexus_transfer::protocol::{
    recv_json_frame, send_json_frame, TransferManifest, TransferRequest,
};
use nexus_transfer::storage::WorkloadStorageManager;
use nexus_worker::assignment_handler::WorkerAssignmentHandler;
use nexus_worker::sysinfo_collector::collect_system_snapshot;
use sysinfo::System;
use tokio::net::TcpStream;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

#[derive(Parser, Debug)]
#[command(name = "worker", about = "NEXUS Distributed Computing Worker Node")]
struct Args {
    /// Master node IPv4/IPv6 address or hostname (no hardcoded default)
    #[arg(long, env = "NEXUS_MASTER_IP")]
    master_ip: String,

    /// Master node gRPC port
    #[arg(long, env = "NEXUS_MASTER_PORT", default_value_t = 50051)]
    master_port: u16,

    /// Optional custom worker ID (auto-generated if omitted)
    #[arg(long, env = "NEXUS_WORKER_ID")]
    worker_id: Option<String>,

    /// Reconnect delay in seconds when connection is lost
    #[arg(long, default_value_t = 3)]
    reconnect_delay_secs: u64,

    /// Master TCP file transfer port
    #[arg(long, env = "NEXUS_TRANSFER_PORT", default_value_t = 50052)]
    transfer_port: u16,

    /// Master TCP result upload port
    #[arg(long, env = "NEXUS_RESULT_PORT", default_value_t = 50053)]
    result_port: u16,

    /// Local working directory for received workloads
    #[arg(long, default_value = "nexus_worker_data")]
    work_dir: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let mut sys = System::new_all();
    let initial_snap = collect_system_snapshot(&mut sys);

    let worker_id = match args.worker_id {
        Some(id) => id,
        None => load_or_create_worker_id(&args.work_dir, &initial_snap.hostname),
    };

    let endpoint = format!("http://{}:{}", args.master_ip, args.master_port);
    let transfer_addr = format!("{}:{}", args.master_ip, args.transfer_port);
    let result_addr = format!("{}:{}", args.master_ip, args.result_port);
    info!(
        worker_id = %worker_id,
        master = %endpoint,
        os = %format!("{} {}", initial_snap.os_name, initial_snap.os_version),
        cpu = %format!("{} ({} cores)", initial_snap.cpu_brand, initial_snap.cpu_cores),
        ram_mb = initial_snap.total_memory_mb,
        "Starting NEXUS Worker"
    );

    let mut backoff_secs = args.reconnect_delay_secs.max(1);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!(worker_id = %worker_id, "Shutdown signal (Ctrl+C) received; exiting NEXUS Worker");
                break;
            }
            res = run_worker_session(
                &endpoint,
                &transfer_addr,
                &result_addr,
                &args.work_dir,
                &worker_id,
                &mut sys,
            ) => {
                match res {
                    Ok(()) => {
                        backoff_secs = args.reconnect_delay_secs.max(1);
                        warn!("Worker session ended; reconnecting in {}s...", backoff_secs);
                    }
                    Err(err) => {
                        error!(
                            "Connection/session error: {}. Reconnecting in {}s...",
                            err, backoff_secs
                        );
                        backoff_secs = (backoff_secs * 2).min(30);
                    }
                }
            }
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!(worker_id = %worker_id, "Shutdown signal (Ctrl+C) received during backoff; exiting NEXUS Worker");
                break;
            }
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
        }
    }

    Ok(())
}

async fn run_worker_session(
    endpoint: &str,
    transfer_addr: &str,
    result_addr: &str,
    work_dir: &str,
    worker_id: &str,
    sys: &mut System,
) -> Result<(), Box<dyn std::error::Error>> {
    info!("Connecting to NEXUS Master at {}...", endpoint);
    let mut client = NexusControlClient::connect(endpoint.to_string()).await?;

    let docker_available = match DockerRuntime::connect_local() {
        Ok(rt) => rt.check_availability().await.is_ok(),
        Err(_) => false,
    };
    let supported_runtimes = if docker_available {
        vec!["docker".to_string()]
    } else {
        vec![]
    };

    let snap = collect_system_snapshot(sys);
    let reg_req = WorkerRegistration {
        worker_id: worker_id.to_string(),
        hostname: snap.hostname,
        os_name: snap.os_name,
        os_version: snap.os_version,
        cpu_brand: snap.cpu_brand,
        cpu_cores: snap.cpu_cores,
        total_memory_mb: snap.total_memory_mb,
        available_memory_mb: snap.available_memory_mb,
        architecture: std::env::consts::ARCH.to_string(),
        docker_available,
        agent_version: env!("CARGO_PKG_VERSION").to_string(),
        network_address: String::new(),
        supported_runtimes,
    };

    let reg_resp = client.register_worker(reg_req).await?.into_inner();
    if !reg_resp.accepted {
        return Err(format!("Registration rejected by master: {}", reg_resp.message).into());
    }

    let hb_interval_secs = reg_resp.heartbeat_interval_secs.max(1);
    info!(
        "Registered with master: {} (heartbeat every {}s)",
        reg_resp.message, hb_interval_secs
    );

    // Subscribe to job offers and assignments from master
    let mut stream_client = client.clone();
    let mut directive_stream = stream_client
        .subscribe_assignments(WorkerSubscribeRequest {
            worker_id: worker_id.to_string(),
        })
        .await?
        .into_inner();

    let handler = WorkerAssignmentHandler::new();
    let mut assign_client = client.clone();
    let transfer_addr_owned = transfer_addr.to_string();
    let result_addr_owned = result_addr.to_string();
    let storage = WorkloadStorageManager::new(work_dir);
    let assign_task = tokio::spawn(async move {
        let mut sys_local = System::new_all();
        while let Ok(Some(msg)) = directive_stream.message().await {
            match msg.directive {
                Some(Directive::Offer(offer)) => {
                    let snap = collect_system_snapshot(&mut sys_local);
                    info!(
                        job_id = %offer.job_id,
                        assignment_id = %offer.assignment_id,
                        cpu = offer.cpu_cores_required,
                        ram_mb = offer.ram_mb_required,
                        "Received JobOffer for '{}'",
                        offer.job_name
                    );
                    let resp = handler
                        .handle_offer(&offer, snap.cpu_cores, snap.available_memory_mb)
                        .await;
                    info!(
                        job_id = %offer.job_id,
                        accepted = resp.accepted,
                        reason = %resp.reason,
                        "Sending JobOfferResponse"
                    );
                    if let Err(e) = assign_client.respond_job_offer(resp).await {
                        warn!("Failed to send JobOfferResponse: {}", e);
                        break;
                    }
                }
                Some(Directive::Assignment(assignment)) => {
                    info!(
                        job_id = %assignment.job_id,
                        assignment_id = %assignment.assignment_id,
                        "Received JobAssignment for '{}'",
                        assignment.job_name
                    );
                    let ack = handler.handle_assignment(&assignment).await;
                    info!(
                        job_id = %assignment.job_id,
                        acknowledged = ack.acknowledged,
                        "Sending JobAcknowledgement"
                    );
                    if let Err(e) = assign_client.acknowledge_job_assignment(ack).await {
                        warn!("Failed to send JobAcknowledgement: {}", e);
                        break;
                    }

                    // Initiate chunked TCP workload transfer (no execution in Phase 2.3)
                    match receive_workload_files(
                        &transfer_addr_owned,
                        &storage,
                        &assignment.job_id,
                        &assignment.workload_id,
                        &assignment.worker_id,
                    )
                    .await
                    {
                        Ok(count) => {
                            info!(
                                job_id = %assignment.job_id,
                                workload_id = %assignment.workload_id,
                                "Received and verified {} workload file(s) -> READY",
                                count
                            );
                            run_container_for_job(
                                &mut assign_client,
                                &storage,
                                &handler,
                                &result_addr_owned,
                                &assignment,
                            )
                            .await;
                        }
                        Err(e) => error!(
                            job_id = %assignment.job_id,
                            "Workload transfer failed: {}",
                            e
                        ),
                    }
                }
                None => {}
            }
        }
    });

    let mut interval = tokio::time::interval(Duration::from_secs(hb_interval_secs));
    // Consume the immediate first tick so we wait one full interval after registration
    interval.tick().await;

    loop {
        interval.tick().await;
        let snap = collect_system_snapshot(sys);
        let timestamp_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let hb = Heartbeat {
            worker_id: worker_id.to_string(),
            status: WorkerStatus::Online as i32,
            available_memory_mb: snap.available_memory_mb,
            cpu_usage_percent: snap.cpu_usage_percent,
            timestamp_unix_ms,
            disk_free_mb: 0,
            active_jobs: 0,
            active_containers: 0,
            network_mbps: 0.0,
        };

        let resp = client.send_heartbeat(hb).await?.into_inner();
        if !resp.acknowledged {
            assign_task.abort();
            return Err(format!("Heartbeat not acknowledged: {}", resp.message).into());
        }
        info!(
            "Heartbeat acknowledged (avail RAM: {} MB, CPU: {:.1}%)",
            snap.available_memory_mb, snap.cpu_usage_percent
        );
    }
}

async fn receive_workload_files(
    transfer_addr: &str,
    storage: &WorkloadStorageManager,
    job_id: &str,
    workload_id: &str,
    worker_id: &str,
) -> Result<usize, String> {
    let mut stream = TcpStream::connect(transfer_addr).await.map_err(|e| {
        format!(
            "Failed to connect to transfer server {}: {}",
            transfer_addr, e
        )
    })?;

    send_json_frame(
        &mut stream,
        &TransferRequest {
            job_id: job_id.to_string(),
            workload_id: workload_id.to_string(),
            worker_id: worker_id.to_string(),
        },
    )
    .await?;

    let manifest: TransferManifest = recv_json_frame(&mut stream).await?;
    for _ in 0..manifest.file_count {
        let saved = storage.receive_file(&mut stream).await?;
        info!(job_id = %job_id, path = %saved.display(), "Verified and saved file");
    }
    Ok(manifest.file_count)
}

async fn run_container_for_job(
    client: &mut NexusControlClient<tonic::transport::Channel>,
    storage: &WorkloadStorageManager,
    handler: &WorkerAssignmentHandler,
    result_addr: &str,
    assignment: &nexus_proto::v1::JobAssignment,
) {
    let Ok(runtime) = DockerRuntime::connect_local() else {
        warn!(job_id = %assignment.job_id, "Docker client unavailable; skipping container execution");
        handler.release_resources(&assignment.assignment_id).await;
        return;
    };
    if let Err(e) = runtime.check_availability().await {
        warn!(job_id = %assignment.job_id, "Docker Engine not running ({}); skipping execution", e);
        handler.release_resources(&assignment.assignment_id).await;
        return;
    }

    let job_dir = match storage.job_workload_dir(&assignment.job_id, &assignment.workload_id) {
        Ok(d) => d,
        Err(e) => {
            error!(job_id = %assignment.job_id, "Invalid job dir: {}", e);
            handler.release_resources(&assignment.assignment_id).await;
            return;
        }
    };
    let host_input_dir = job_dir.join("inputs");
    let host_output_dir = job_dir.join("output");
    let _ = tokio::fs::create_dir_all(&host_output_dir).await;

    let image_ref = format!("nexus-{}:latest", assignment.workload_id);
    let _ = client
        .report_job_status(JobExecutionStatusUpdate {
            job_id: assignment.job_id.clone(),
            worker_id: assignment.worker_id.clone(),
            container_id: String::new(),
            status: "STARTING".to_string(),
            exit_code: 0,
            duration_ms: 0,
            message: "Starting container".to_string(),
        })
        .await;

    let spec = ContainerSpec {
        job_id: assignment.job_id.clone(),
        workload_id: assignment.workload_id.clone(),
        image_ref,
        expected_digest: String::new(),
        cpu_cores: assignment.cpu_cores_required,
        ram_mb: assignment.ram_mb_required,
        entrypoint: None,
        command_args: Vec::new(),
        env_vars: Vec::new(),
        host_input_dir,
        host_output_dir: host_output_dir.clone(),
        container_input_dir: "/nexus/input".to_string(),
        container_output_dir: "/nexus/output".to_string(),
        timeout: Duration::from_secs(300),
    };

    match runtime.create_and_start(&spec).await {
        Ok(container_id) => {
            info!(job_id = %assignment.job_id, container_id = %container_id, "Container started -> RUNNING");
            let _ = client
                .report_job_status(JobExecutionStatusUpdate {
                    job_id: assignment.job_id.clone(),
                    worker_id: assignment.worker_id.clone(),
                    container_id: container_id.clone(),
                    status: "RUNNING".to_string(),
                    exit_code: 0,
                    duration_ms: 0,
                    message: "Container running".to_string(),
                })
                .await;

            match runtime.wait_and_collect(&container_id, spec.timeout).await {
                Ok(res) => {
                    let _ = client
                        .report_job_status(JobExecutionStatusUpdate {
                            job_id: assignment.job_id.clone(),
                            worker_id: assignment.worker_id.clone(),
                            container_id: container_id.clone(),
                            status: "COLLECTING_RESULTS".to_string(),
                            exit_code: res.exit_code,
                            duration_ms: res.duration_ms,
                            message: "Collecting and uploading results".to_string(),
                        })
                        .await;

                    if let Err(e) = upload_job_results(
                        result_addr,
                        assignment,
                        &container_id,
                        res.exit_code,
                        res.duration_ms,
                        &res.logs,
                        &host_output_dir,
                    )
                    .await
                    {
                        error!(job_id = %assignment.job_id, "Failed to upload results: {}", e);
                        let _ = client
                            .report_job_status(JobExecutionStatusUpdate {
                                job_id: assignment.job_id.clone(),
                                worker_id: assignment.worker_id.clone(),
                                container_id: container_id.clone(),
                                status: "FAILED".to_string(),
                                exit_code: res.exit_code,
                                duration_ms: res.duration_ms,
                                message: format!("Result upload failed: {}", e),
                            })
                            .await;
                    } else {
                        info!(
                            job_id = %assignment.job_id,
                            container_id = %container_id,
                            "Results uploaded and verified by master"
                        );
                    }
                }
                Err(e) => {
                    error!(job_id = %assignment.job_id, "Container wait failed: {}", e);
                }
            }

            let _ = runtime.stop_and_remove(&container_id).await;
        }
        Err(e) => {
            error!(job_id = %assignment.job_id, "Failed to start container: {}", e);
            let _ = client
                .report_job_status(JobExecutionStatusUpdate {
                    job_id: assignment.job_id.clone(),
                    worker_id: assignment.worker_id.clone(),
                    container_id: String::new(),
                    status: "FAILED".to_string(),
                    exit_code: -1,
                    duration_ms: 0,
                    message: e,
                })
                .await;
        }
    }

    handler.release_resources(&assignment.assignment_id).await;
    info!(
        job_id = %assignment.job_id,
        "Released reserved CPU/RAM resources for assignment '{}'",
        assignment.assignment_id
    );
}

async fn upload_job_results(
    result_addr: &str,
    assignment: &nexus_proto::v1::JobAssignment,
    container_id: &str,
    exit_code: i64,
    duration_ms: u64,
    logs: &str,
    output_dir: &std::path::Path,
) -> Result<(), String> {
    use nexus_transfer::protocol::{
        file_sha256_hex, send_chunk, send_json_frame, ChunkAck, FileRole, FileTransferHeader,
        FileTransferHeaderAck, ResultFileEntry, ResultManifest, ResultUploadAck, TransferComplete,
        TransferCompleteAck, DEFAULT_CHUNK_SIZE,
    };

    let mut entries = Vec::new();
    let mut file_paths = Vec::new();

    if output_dir.exists() {
        let mut rd = tokio::fs::read_dir(output_dir)
            .await
            .map_err(|e| e.to_string())?;
        while let Some(entry) = rd.next_entry().await.map_err(|e| e.to_string())? {
            let path = entry.path();
            if path.is_file() {
                let filename = entry.file_name().to_string_lossy().to_string();
                let (size_bytes, sha256) = file_sha256_hex(&path).await?;
                entries.push(ResultFileEntry {
                    filename: filename.clone(),
                    relative_path: filename,
                    size_bytes,
                    sha256,
                });
                file_paths.push(path);
            }
        }
    }

    let manifest = ResultManifest {
        job_id: assignment.job_id.clone(),
        workload_id: assignment.workload_id.clone(),
        worker_id: assignment.worker_id.clone(),
        container_id: container_id.to_string(),
        exit_code,
        execution_duration_ms: duration_ms,
        output_files: entries.clone(),
        completed_at: format!("{:?}", SystemTime::now()),
        stdout: logs.to_string(),
        stderr: String::new(),
    };

    let mut stream = TcpStream::connect(result_addr)
        .await
        .map_err(|e| format!("Failed to connect to result server {}: {}", result_addr, e))?;

    send_json_frame(&mut stream, &manifest).await?;
    let ack: ResultUploadAck = recv_json_frame(&mut stream).await?;
    if !ack.accepted {
        return Err(format!("Master rejected result upload: {}", ack.message));
    }
    if ack.already_completed {
        return Ok(());
    }

    for (entry, path) in entries.iter().zip(file_paths.iter()) {
        let bytes = tokio::fs::read(path).await.map_err(|e| e.to_string())?;
        send_json_frame(
            &mut stream,
            &FileTransferHeader {
                job_id: assignment.job_id.clone(),
                workload_id: assignment.workload_id.clone(),
                role: FileRole::Input,
                relative_path: entry.relative_path.clone(),
                total_size_bytes: entry.size_bytes,
                sha256: entry.sha256.clone(),
                chunk_size: DEFAULT_CHUNK_SIZE,
            },
        )
        .await?;

        let hdr_ack: FileTransferHeaderAck = recv_json_frame(&mut stream).await?;
        if !hdr_ack.accepted {
            return Err(format!("Master rejected result file: {}", hdr_ack.message));
        }

        let mut offset = hdr_ack.resume_offset as usize;
        let mut seq: u64 = 0;
        while offset < bytes.len() {
            let end = (offset + DEFAULT_CHUNK_SIZE).min(bytes.len());
            send_chunk(&mut stream, seq, offset as u64, &bytes[offset..end]).await?;
            let chunk_ack: ChunkAck = recv_json_frame(&mut stream).await?;
            if !chunk_ack.ok {
                return Err(format!(
                    "Result chunk {} failed: {}",
                    seq, chunk_ack.message
                ));
            }
            offset = end;
            seq += 1;
        }

        send_json_frame(
            &mut stream,
            &TransferComplete {
                total_chunks: seq,
                sha256: entry.sha256.clone(),
            },
        )
        .await?;
        let comp_ack: TransferCompleteAck = recv_json_frame(&mut stream).await?;
        if !comp_ack.verified {
            return Err(format!("Result verification failed: {}", comp_ack.message));
        }
    }

    Ok(())
}

fn load_or_create_worker_id(work_dir: &str, hostname: &str) -> String {
    let dir = std::path::Path::new(work_dir);
    let id_file = dir.join("worker_id.txt");
    if let Ok(existing) = std::fs::read_to_string(&id_file) {
        let trimmed = existing.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let short_id = &Uuid::new_v4().to_string()[..8];
    let new_id = format!("{}-{}", hostname, short_id);
    let _ = std::fs::create_dir_all(dir);
    let _ = std::fs::write(&id_file, &new_id);
    new_id
}
