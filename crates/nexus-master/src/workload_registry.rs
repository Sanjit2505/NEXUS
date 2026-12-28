use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadManifest {
    pub workload_id: String,
    pub workload_name: String,
    pub version: String,
    pub description: String,
    pub supported_operating_systems: Vec<String>,
    pub supported_architectures: Vec<String>,
    pub executable_path: String,
    pub executable_sha256: String,
    pub input_files: Vec<String>,
    pub total_size_bytes: u64,
    pub cpu_cores_required: u32,
    pub ram_mb_required: u64,
    pub gpu_required: Option<String>,
    #[serde(skip)]
    pub package_dir: PathBuf,
}

#[derive(Debug, Clone, Default)]
pub struct WorkloadRegistry {
    workloads: Arc<RwLock<HashMap<String, WorkloadManifest>>>,
}

impl WorkloadRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register_workload(&self, manifest: WorkloadManifest) -> Result<(), String> {
        if manifest.workload_id.trim().is_empty() {
            return Err("workload_id must not be empty".to_string());
        }
        let mut map = self.workloads.write().await;
        map.insert(manifest.workload_id.clone(), manifest);
        Ok(())
    }

    pub async fn get_workload(&self, workload_id: &str) -> Option<WorkloadManifest> {
        let map = self.workloads.read().await;
        map.get(workload_id).cloned()
    }

    pub async fn list_workloads(&self) -> Vec<WorkloadManifest> {
        let map = self.workloads.read().await;
        let mut list: Vec<WorkloadManifest> = map.values().cloned().collect();
        list.sort_by(|a, b| a.workload_id.cmp(&b.workload_id));
        list
    }

    /// Scans `workloads/<category>/<name>/manifest.json` and registers all valid workloads.
    pub async fn load_from_directory(&self, root: impl AsRef<Path>) -> Result<usize, String> {
        let root = root.as_ref();
        if !root.exists() {
            return Ok(0);
        }
        let mut count = 0;
        let mut categories = tokio::fs::read_dir(root)
            .await
            .map_err(|e| format!("Failed to read '{}': {}", root.display(), e))?;

        while let Some(cat_entry) = categories.next_entry().await.map_err(|e| e.to_string())? {
            if !cat_entry.path().is_dir() {
                continue;
            }
            let mut packages = tokio::fs::read_dir(cat_entry.path())
                .await
                .map_err(|e| e.to_string())?;
            while let Some(pkg_entry) = packages.next_entry().await.map_err(|e| e.to_string())? {
                let pkg_dir = pkg_entry.path();
                if !pkg_dir.is_dir() {
                    continue;
                }
                let manifest_path = pkg_dir.join("manifest.json");
                if manifest_path.exists() {
                    let raw = tokio::fs::read_to_string(&manifest_path)
                        .await
                        .map_err(|e| e.to_string())?;
                    let mut manifest: WorkloadManifest = serde_json::from_str(&raw)
                        .map_err(|e| format!("Invalid {}: {}", manifest_path.display(), e))?;
                    manifest.package_dir = pkg_dir;
                    self.register_workload(manifest).await?;
                    count += 1;
                }
            }
        }
        Ok(count)
    }
}
