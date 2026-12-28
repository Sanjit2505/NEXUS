use std::net::SocketAddr;
use std::path::Path;

use nexus_transfer::protocol::{
    file_sha256_hex, recv_json_frame, sanitize_relative_path, send_chunk, send_json_frame,
    ChunkAck, FileRole, FileTransferHeader, FileTransferHeaderAck, TransferComplete,
    TransferCompleteAck, TransferManifest, TransferRequest, DEFAULT_CHUNK_SIZE,
};
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};

use crate::job::JobStatus;
use crate::job_manager::JobManager;
use crate::workload_registry::WorkloadRegistry;

pub async fn run_transfer_server(
    addr: SocketAddr,
    workload_registry: WorkloadRegistry,
    job_manager: JobManager,
    chunk_size: usize,
) -> Result<(), String> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| format!("Failed to bind transfer server on {}: {}", addr, e))?;
    info!("NEXUS File Transfer TCP server listening on {}", addr);

    loop {
        let (stream, peer) = listener.accept().await.map_err(|e| e.to_string())?;
        let wl_reg = workload_registry.clone();
        let jm = job_manager.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_transfer_client(stream, wl_reg, jm, chunk_size).await {
                error!(peer = %peer, "Transfer session failed: {}", e);
            }
        });
    }
}

async fn handle_transfer_client(
    mut stream: TcpStream,
    workload_registry: WorkloadRegistry,
    job_manager: JobManager,
    chunk_size: usize,
) -> Result<(), String> {
    let req: TransferRequest = recv_json_frame(&mut stream).await?;
    info!(
        job_id = %req.job_id,
        workload_id = %req.workload_id,
        worker_id = %req.worker_id,
        "Starting workload transfer"
    );

    let manifest = workload_registry
        .get_workload(&req.workload_id)
        .await
        .ok_or_else(|| format!("Workload '{}' not found in registry", req.workload_id))?;

    let _ = job_manager
        .transition_status(&req.job_id, JobStatus::Transferring)
        .await;

    let mut files_to_send: Vec<(FileRole, String)> =
        vec![(FileRole::Executable, manifest.executable_path.clone())];
    for input in &manifest.input_files {
        files_to_send.push((FileRole::Input, input.clone()));
    }

    send_json_frame(
        &mut stream,
        &TransferManifest {
            file_count: files_to_send.len(),
        },
    )
    .await?;

    let chunk_sz = if chunk_size == 0 {
        DEFAULT_CHUNK_SIZE
    } else {
        chunk_size
    };

    for (role, rel_path) in files_to_send {
        let clean_rel = sanitize_relative_path(&rel_path)?;
        let full_path = manifest.package_dir.join(&clean_rel);
        if let Err(e) = send_single_file(
            &mut stream,
            &req.job_id,
            &req.workload_id,
            role,
            &rel_path,
            &full_path,
            chunk_sz,
        )
        .await
        {
            let _ = job_manager
                .transition_status(&req.job_id, JobStatus::Failed)
                .await;
            return Err(e);
        }
    }

    job_manager
        .transition_status(&req.job_id, JobStatus::Ready)
        .await?;
    info!(
        job_id = %req.job_id,
        worker_id = %req.worker_id,
        "Workload transfer complete and verified -> job READY"
    );

    Ok(())
}

pub async fn send_single_file(
    stream: &mut TcpStream,
    job_id: &str,
    workload_id: &str,
    role: FileRole,
    relative_path: &str,
    full_path: &Path,
    chunk_size: usize,
) -> Result<(), String> {
    let bytes = tokio::fs::read(full_path)
        .await
        .map_err(|e| format!("Failed to read '{}': {}", full_path.display(), e))?;
    let (total_size, sha256) = file_sha256_hex(full_path).await?;

    send_json_frame(
        stream,
        &FileTransferHeader {
            job_id: job_id.to_string(),
            workload_id: workload_id.to_string(),
            role,
            relative_path: relative_path.to_string(),
            total_size_bytes: total_size,
            sha256: sha256.clone(),
            chunk_size,
        },
    )
    .await?;

    let ack: FileTransferHeaderAck = recv_json_frame(stream).await?;
    if !ack.accepted {
        return Err(format!(
            "Worker rejected file '{}': {}",
            relative_path, ack.message
        ));
    }

    let mut offset = ack.resume_offset as usize;
    let mut seq: u64 = 0;

    while offset < bytes.len() {
        let end = (offset + chunk_size).min(bytes.len());
        let chunk = &bytes[offset..end];

        let mut retries = 0;
        loop {
            send_chunk(stream, seq, offset as u64, chunk).await?;
            let chunk_ack: ChunkAck = recv_json_frame(stream).await?;
            if chunk_ack.ok && chunk_ack.sequence == seq {
                break;
            }
            retries += 1;
            if retries >= 3 {
                return Err(format!(
                    "Chunk {} failed after 3 retries: {}",
                    seq, chunk_ack.message
                ));
            }
        }

        offset = end;
        seq += 1;
    }

    send_json_frame(
        stream,
        &TransferComplete {
            total_chunks: seq,
            sha256,
        },
    )
    .await?;

    let complete_ack: TransferCompleteAck = recv_json_frame(stream).await?;
    if !complete_ack.verified {
        return Err(format!(
            "Worker failed integrity verification for '{}': {}",
            relative_path, complete_ack.message
        ));
    }

    Ok(())
}
