use std::path::{Path, PathBuf};

use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::protocol::{
    file_sha256_hex, recv_chunk, recv_json_frame, sanitize_relative_path, send_json_frame,
    ChunkAck, FileTransferHeader, FileTransferHeaderAck, TransferComplete, TransferCompleteAck,
};

#[derive(Debug, Clone)]
pub struct WorkloadStorageManager {
    base_dir: PathBuf,
}

impl WorkloadStorageManager {
    pub fn new(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: base_dir.into(),
        }
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    /// Returns the isolated directory for a specific job and workload.
    pub fn job_workload_dir(&self, job_id: &str, workload_id: &str) -> Result<PathBuf, String> {
        let safe_job = sanitize_relative_path(job_id)?;
        let safe_wl = sanitize_relative_path(workload_id)?;
        Ok(self.base_dir.join("jobs").join(safe_job).join(safe_wl))
    }

    /// Receives a single file over TCP with chunk sequence validation, resume support,
    /// size validation, and SHA-256 verification.
    pub async fn receive_file(&self, stream: &mut TcpStream) -> Result<PathBuf, String> {
        let header: FileTransferHeader = recv_json_frame(stream).await?;
        let rel_path = match sanitize_relative_path(&header.relative_path) {
            Ok(p) => p,
            Err(e) => {
                let _ = send_json_frame(
                    stream,
                    &FileTransferHeaderAck {
                        accepted: false,
                        resume_offset: 0,
                        message: e.clone(),
                    },
                )
                .await;
                return Err(e);
            }
        };

        let target_dir = self.job_workload_dir(&header.job_id, &header.workload_id)?;
        let final_path = target_dir.join(&rel_path);
        if let Some(parent) = final_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| format!("Failed to create dir '{}': {}", parent.display(), e))?;
        }

        let part_path = PathBuf::from(format!("{}.part", final_path.display()));
        let resume_offset = match tokio::fs::metadata(&part_path).await {
            Ok(meta) if meta.len() <= header.total_size_bytes => meta.len(),
            Ok(_) => {
                let _ = tokio::fs::remove_file(&part_path).await;
                0
            }
            Err(_) => 0,
        };

        send_json_frame(
            stream,
            &FileTransferHeaderAck {
                accepted: true,
                resume_offset,
                message: "Ready to receive".to_string(),
            },
        )
        .await?;

        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .open(&part_path)
            .await
            .map_err(|e| format!("Failed to open '{}': {}", part_path.display(), e))?;

        file.seek(std::io::SeekFrom::Start(resume_offset))
            .await
            .map_err(|e| e.to_string())?;

        let mut expected_seq: u64 = 0;
        let mut current_offset: u64 = resume_offset;

        while current_offset < header.total_size_bytes {
            let (chunk_hdr, data) = recv_chunk(stream).await?;
            if chunk_hdr.sequence != expected_seq || chunk_hdr.offset != current_offset {
                let msg = format!(
                    "Sequence/offset mismatch: expected seq={} off={}, got seq={} off={}",
                    expected_seq, current_offset, chunk_hdr.sequence, chunk_hdr.offset
                );
                let _ = send_json_frame(
                    stream,
                    &ChunkAck {
                        sequence: chunk_hdr.sequence,
                        ok: false,
                        message: msg.clone(),
                    },
                )
                .await;
                continue;
            }

            file.write_all(&data).await.map_err(|e| e.to_string())?;
            current_offset += data.len() as u64;
            expected_seq += 1;

            send_json_frame(
                stream,
                &ChunkAck {
                    sequence: chunk_hdr.sequence,
                    ok: true,
                    message: "ok".to_string(),
                },
            )
            .await?;
        }

        file.flush().await.map_err(|e| e.to_string())?;
        drop(file);

        let complete: TransferComplete = recv_json_frame(stream).await?;
        let (actual_size, actual_sha256) = file_sha256_hex(&part_path).await?;

        if actual_size != header.total_size_bytes || actual_sha256 != header.sha256 {
            let _ = tokio::fs::remove_file(&part_path).await;
            let msg = format!(
                "Integrity check failed: expected size={} sha256={}, got size={} sha256={}",
                header.total_size_bytes, header.sha256, actual_size, actual_sha256
            );
            let _ = send_json_frame(
                stream,
                &TransferCompleteAck {
                    verified: false,
                    message: msg.clone(),
                },
            )
            .await;
            return Err(msg);
        }

        if complete.sha256 != actual_sha256 {
            let _ = tokio::fs::remove_file(&part_path).await;
            let msg = "Completion SHA-256 mismatch".to_string();
            let _ = send_json_frame(
                stream,
                &TransferCompleteAck {
                    verified: false,
                    message: msg.clone(),
                },
            )
            .await;
            return Err(msg);
        }

        tokio::fs::rename(&part_path, &final_path)
            .await
            .map_err(|e| format!("Failed to finalize '{}': {}", final_path.display(), e))?;

        send_json_frame(
            stream,
            &TransferCompleteAck {
                verified: true,
                message: "Transfer verified".to_string(),
            },
        )
        .await?;

        Ok(final_path)
    }
}

#[derive(Debug, Clone)]
pub struct MasterResultStorage {
    base_dir: PathBuf,
}

impl MasterResultStorage {
    pub fn new(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: base_dir.into(),
        }
    }

    pub fn job_results_dir(&self, job_id: &str) -> Result<PathBuf, String> {
        let safe_job = sanitize_relative_path(job_id)?;
        Ok(self.base_dir.join("jobs").join(safe_job).join("results"))
    }

    /// Receives a result file into `nexus_master_data/jobs/<job_id>/results/<relative_path>`
    /// with `.part` staging, resume, size validation, and SHA-256 verification.
    pub async fn receive_result_file(
        &self,
        stream: &mut TcpStream,
        expected_job_id: &str,
    ) -> Result<PathBuf, String> {
        let header: FileTransferHeader = recv_json_frame(stream).await?;
        if header.job_id != expected_job_id {
            let msg = format!(
                "Job ID mismatch: expected '{}', got '{}'",
                expected_job_id, header.job_id
            );
            let _ = send_json_frame(
                stream,
                &FileTransferHeaderAck {
                    accepted: false,
                    resume_offset: 0,
                    message: msg.clone(),
                },
            )
            .await;
            return Err(msg);
        }

        let rel_path = match sanitize_relative_path(&header.relative_path) {
            Ok(p) => p,
            Err(e) => {
                let _ = send_json_frame(
                    stream,
                    &FileTransferHeaderAck {
                        accepted: false,
                        resume_offset: 0,
                        message: e.clone(),
                    },
                )
                .await;
                return Err(e);
            }
        };

        let results_dir = self.job_results_dir(expected_job_id)?;
        let final_path = results_dir.join(&rel_path);
        if let Some(parent) = final_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| format!("Failed to create dir '{}': {}", parent.display(), e))?;
        }

        let part_path = PathBuf::from(format!("{}.part", final_path.display()));
        let resume_offset = match tokio::fs::metadata(&part_path).await {
            Ok(meta) if meta.len() <= header.total_size_bytes => meta.len(),
            Ok(_) => {
                let _ = tokio::fs::remove_file(&part_path).await;
                0
            }
            Err(_) => 0,
        };

        send_json_frame(
            stream,
            &FileTransferHeaderAck {
                accepted: true,
                resume_offset,
                message: "Ready to receive result file".to_string(),
            },
        )
        .await?;

        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .open(&part_path)
            .await
            .map_err(|e| format!("Failed to open '{}': {}", part_path.display(), e))?;

        file.seek(std::io::SeekFrom::Start(resume_offset))
            .await
            .map_err(|e| e.to_string())?;

        let mut expected_seq: u64 = 0;
        let mut current_offset: u64 = resume_offset;

        while current_offset < header.total_size_bytes {
            let (chunk_hdr, data) = recv_chunk(stream).await?;
            if chunk_hdr.sequence != expected_seq || chunk_hdr.offset != current_offset {
                let msg = format!(
                    "Sequence/offset mismatch: expected seq={} off={}, got seq={} off={}",
                    expected_seq, current_offset, chunk_hdr.sequence, chunk_hdr.offset
                );
                let _ = send_json_frame(
                    stream,
                    &ChunkAck {
                        sequence: chunk_hdr.sequence,
                        ok: false,
                        message: msg,
                    },
                )
                .await;
                continue;
            }

            file.write_all(&data).await.map_err(|e| e.to_string())?;
            current_offset += data.len() as u64;
            expected_seq += 1;

            send_json_frame(
                stream,
                &ChunkAck {
                    sequence: chunk_hdr.sequence,
                    ok: true,
                    message: "ok".to_string(),
                },
            )
            .await?;
        }

        file.flush().await.map_err(|e| e.to_string())?;
        drop(file);

        let complete: TransferComplete = recv_json_frame(stream).await?;
        let (actual_size, actual_sha256) = file_sha256_hex(&part_path).await?;

        if actual_size != header.total_size_bytes
            || actual_sha256 != header.sha256
            || complete.sha256 != actual_sha256
        {
            let _ = tokio::fs::remove_file(&part_path).await;
            let msg = format!(
                "Result integrity check failed: expected size={} sha256={}, got size={} sha256={}",
                header.total_size_bytes, header.sha256, actual_size, actual_sha256
            );
            let _ = send_json_frame(
                stream,
                &TransferCompleteAck {
                    verified: false,
                    message: msg.clone(),
                },
            )
            .await;
            return Err(msg);
        }

        tokio::fs::rename(&part_path, &final_path)
            .await
            .map_err(|e| format!("Failed to finalize '{}': {}", final_path.display(), e))?;

        send_json_frame(
            stream,
            &TransferCompleteAck {
                verified: true,
                message: "Result verified".to_string(),
            },
        )
        .await?;

        Ok(final_path)
    }
}
