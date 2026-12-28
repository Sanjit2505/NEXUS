use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const DEFAULT_CHUNK_SIZE: usize = 64 * 1024; // 64 KB
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024; // 16 MB safety cap

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileRole {
    Executable,
    Input,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferRequest {
    pub job_id: String,
    pub workload_id: String,
    pub worker_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferManifest {
    pub file_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileTransferHeader {
    pub job_id: String,
    pub workload_id: String,
    pub role: FileRole,
    pub relative_path: String,
    pub total_size_bytes: u64,
    pub sha256: String,
    pub chunk_size: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileTransferHeaderAck {
    pub accepted: bool,
    pub resume_offset: u64,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkHeader {
    pub sequence: u64,
    pub offset: u64,
    pub length: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkAck {
    pub sequence: u64,
    pub ok: bool,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferComplete {
    pub total_chunks: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferCompleteAck {
    pub verified: bool,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultFileEntry {
    pub filename: String,
    pub relative_path: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultManifest {
    pub job_id: String,
    pub workload_id: String,
    pub worker_id: String,
    pub container_id: String,
    pub exit_code: i64,
    pub execution_duration_ms: u64,
    pub output_files: Vec<ResultFileEntry>,
    pub completed_at: String,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResultUploadAck {
    pub accepted: bool,
    pub already_completed: bool,
    pub message: String,
}

/// Prevents path traversal and unsafe destination paths.
pub fn sanitize_relative_path(raw: &str) -> Result<PathBuf, String> {
    if raw.trim().is_empty() {
        return Err("Path must not be empty".to_string());
    }
    if raw.contains('\0') {
        return Err("Path contains null byte".to_string());
    }
    let normalized = raw.replace('\\', "/");
    if normalized.starts_with('/') || (normalized.len() >= 2 && normalized.as_bytes()[1] == b':') {
        return Err(format!(
            "Absolute or drive-prefixed path rejected: '{}'",
            raw
        ));
    }
    let path = Path::new(&normalized);
    let mut clean = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(format!(
                    "Unsafe path traversal component rejected: '{}'",
                    raw
                ));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(format!("Path resolved to empty: '{}'", raw));
    }
    Ok(clean)
}

/// Computes the hex-encoded SHA-256 digest of a byte slice.
pub fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

/// Computes the hex-encoded SHA-256 digest of a file on disk.
pub async fn file_sha256_hex(path: &Path) -> Result<(u64, String), String> {
    let bytes = tokio::fs::read(path)
        .await
        .map_err(|e| format!("Failed to read '{}': {}", path.display(), e))?;
    let len = bytes.len() as u64;
    Ok((len, sha256_hex(&bytes)))
}

pub async fn send_json_frame<T: Serialize>(stream: &mut TcpStream, msg: &T) -> Result<(), String> {
    let payload = serde_json::to_vec(msg).map_err(|e| e.to_string())?;
    let len = payload.len() as u32;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .map_err(|e| e.to_string())?;
    stream
        .write_all(&payload)
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn recv_json_frame<T: for<'de> Deserialize<'de>>(
    stream: &mut TcpStream,
) -> Result<T, String> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .map_err(|e| e.to_string())?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(format!(
            "Frame size {} exceeds maximum {}",
            len, MAX_FRAME_BYTES
        ));
    }
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| e.to_string())?;
    serde_json::from_slice(&buf).map_err(|e| e.to_string())
}

pub async fn send_chunk(
    stream: &mut TcpStream,
    sequence: u64,
    offset: u64,
    data: &[u8],
) -> Result<(), String> {
    let header = ChunkHeader {
        sequence,
        offset,
        length: data.len(),
    };
    send_json_frame(stream, &header).await?;
    stream.write_all(data).await.map_err(|e| e.to_string())?;
    Ok(())
}

pub async fn recv_chunk(stream: &mut TcpStream) -> Result<(ChunkHeader, Vec<u8>), String> {
    let header: ChunkHeader = recv_json_frame(stream).await?;
    if header.length > MAX_FRAME_BYTES {
        return Err(format!("Chunk length {} exceeds maximum", header.length));
    }
    let mut data = vec![0u8; header.length];
    stream
        .read_exact(&mut data)
        .await
        .map_err(|e| e.to_string())?;
    Ok((header, data))
}
