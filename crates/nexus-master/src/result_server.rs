use std::net::SocketAddr;
use std::path::PathBuf;

use nexus_transfer::protocol::{
    recv_json_frame, sanitize_relative_path, send_json_frame, ResultManifest, ResultUploadAck,
};
use nexus_transfer::storage::MasterResultStorage;
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};

use crate::assignment_manager::AssignmentManager;
use crate::job::JobStatus;
use crate::job_manager::JobManager;
use crate::registry::WorkerRegistry;

pub async fn run_result_server(
    addr: SocketAddr,
    master_data_dir: PathBuf,
    job_manager: JobManager,
    assignment_manager: AssignmentManager,
) -> Result<(), String> {
    run_result_server_with_registry(addr, master_data_dir, job_manager, assignment_manager, None)
        .await
}

pub async fn run_result_server_with_registry(
    addr: SocketAddr,
    master_data_dir: PathBuf,
    job_manager: JobManager,
    assignment_manager: AssignmentManager,
    registry: Option<WorkerRegistry>,
) -> Result<(), String> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| format!("Failed to bind result server on {}: {}", addr, e))?;
    info!("NEXUS Result Receiver TCP server listening on {}", addr);

    let storage = MasterResultStorage::new(master_data_dir);

    loop {
        let (stream, peer) = listener.accept().await.map_err(|e| e.to_string())?;
        let st = storage.clone();
        let jm = job_manager.clone();
        let am = assignment_manager.clone();
        let reg = registry.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_result_client_with_registry(stream, st, jm, am, reg).await {
                error!(peer = %peer, "Result upload session failed: {}", e);
            }
        });
    }
}

pub async fn handle_result_client(
    stream: TcpStream,
    storage: MasterResultStorage,
    job_manager: JobManager,
    assignment_manager: AssignmentManager,
) -> Result<(), String> {
    handle_result_client_with_registry(stream, storage, job_manager, assignment_manager, None).await
}

pub async fn handle_result_client_with_registry(
    mut stream: TcpStream,
    storage: MasterResultStorage,
    job_manager: JobManager,
    assignment_manager: AssignmentManager,
    registry: Option<WorkerRegistry>,
) -> Result<(), String> {
    let manifest: ResultManifest = recv_json_frame(&mut stream).await?;
    let job_id = manifest.job_id.clone();

    let Some(job) = job_manager.get_job(&job_id).await else {
        let msg = format!("Unknown job_id '{}'", job_id);
        let _ = send_json_frame(
            &mut stream,
            &ResultUploadAck {
                accepted: false,
                already_completed: false,
                message: msg.clone(),
            },
        )
        .await;
        return Err(msg);
    };

    if job.status == JobStatus::Completed {
        let _ = send_json_frame(
            &mut stream,
            &ResultUploadAck {
                accepted: true,
                already_completed: true,
                message: "Job already COMPLETED; duplicate result ignored".to_string(),
            },
        )
        .await;
        return Ok(());
    }

    // Validate worker assignment
    if let Some(res) = assignment_manager.get_reservation(&job_id).await {
        if res.worker_id != manifest.worker_id {
            let msg = format!(
                "Unauthorized worker '{}': job '{}' is assigned to '{}'",
                manifest.worker_id, job_id, res.worker_id
            );
            let _ = send_json_frame(
                &mut stream,
                &ResultUploadAck {
                    accepted: false,
                    already_completed: false,
                    message: msg.clone(),
                },
            )
            .await;
            return Err(msg);
        }
    }

    // Validate all relative paths upfront
    for entry in &manifest.output_files {
        if let Err(e) = sanitize_relative_path(&entry.relative_path) {
            let _ = send_json_frame(
                &mut stream,
                &ResultUploadAck {
                    accepted: false,
                    already_completed: false,
                    message: e.clone(),
                },
            )
            .await;
            return Err(e);
        }
    }

    send_json_frame(
        &mut stream,
        &ResultUploadAck {
            accepted: true,
            already_completed: false,
            message: "Ready to receive result files".to_string(),
        },
    )
    .await?;

    // Receive and verify every output file
    for _ in 0..manifest.output_files.len() {
        if let Err(e) = storage.receive_result_file(&mut stream, &job_id).await {
            job_manager
                .update_execution_info(
                    &job_id,
                    Some(manifest.container_id.clone()),
                    Some(manifest.exit_code),
                    Some(format!("Result transfer failed: {}", e)),
                )
                .await;
            let _ = job_manager
                .transition_status(&job_id, JobStatus::Failed)
                .await;
            return Err(e);
        }
    }

    // Save result_manifest.json and logs
    let results_dir = storage.job_results_dir(&job_id)?;
    let logs_dir = results_dir.join("logs");
    tokio::fs::create_dir_all(&logs_dir)
        .await
        .map_err(|e| e.to_string())?;

    let manifest_json = serde_json::to_string_pretty(&manifest).map_err(|e| e.to_string())?;
    tokio::fs::write(results_dir.join("result_manifest.json"), manifest_json)
        .await
        .map_err(|e| e.to_string())?;
    tokio::fs::write(logs_dir.join("stdout.log"), &manifest.stdout)
        .await
        .map_err(|e| e.to_string())?;
    tokio::fs::write(logs_dir.join("stderr.log"), &manifest.stderr)
        .await
        .map_err(|e| e.to_string())?;

    if manifest.exit_code != 0 {
        let reason = format!("Container exited with nonzero code {}", manifest.exit_code);
        job_manager
            .update_execution_info(
                &job_id,
                Some(manifest.container_id),
                Some(manifest.exit_code),
                Some(reason.clone()),
            )
            .await;
        let _ = job_manager
            .transition_status(&job_id, JobStatus::Failed)
            .await;
        if let Some(ref reg) = registry {
            assignment_manager.release_job_resources(&job_id, reg).await;
        }
        return Err(reason);
    }

    job_manager
        .update_execution_info(
            &job_id,
            Some(manifest.container_id),
            Some(manifest.exit_code),
            None,
        )
        .await;
    job_manager
        .transition_status(&job_id, JobStatus::Completed)
        .await?;
    if let Some(ref reg) = registry {
        assignment_manager.release_job_resources(&job_id, reg).await;
    }

    info!(
        job_id = %job_id,
        worker_id = %manifest.worker_id,
        files = manifest.output_files.len(),
        "All results verified and stored -> job COMPLETED"
    );

    Ok(())
}
