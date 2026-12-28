use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DockerEngineInfo {
    pub version: String,
    pub os_type: String,
    pub architecture: String,
}

#[derive(Debug, Clone)]
pub struct ContainerSpec {
    pub job_id: String,
    pub workload_id: String,
    pub image_ref: String,
    pub expected_digest: String,
    pub cpu_cores: u32,
    pub ram_mb: u64,
    pub entrypoint: Option<Vec<String>>,
    pub command_args: Vec<String>,
    pub env_vars: Vec<String>,
    pub host_input_dir: PathBuf,
    pub host_output_dir: PathBuf,
    pub container_input_dir: String,
    pub container_output_dir: String,
    pub timeout: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContainerExitResult {
    pub container_id: String,
    pub exit_code: i64,
    pub duration_ms: u64,
    pub timed_out: bool,
    pub logs: String,
}

#[async_trait]
pub trait WorkloadRuntime: Send + Sync {
    async fn check_availability(&self) -> Result<DockerEngineInfo, String>;
    async fn image_exists(&self, image_ref: &str) -> Result<bool, String>;
    async fn verify_image_digest(
        &self,
        image_ref: &str,
        expected_digest: &str,
    ) -> Result<bool, String>;
    async fn load_image_archive(&self, tar_path: &PathBuf) -> Result<(), String>;
    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<String, String>;
    async fn wait_and_collect(
        &self,
        container_id: &str,
        timeout: Duration,
    ) -> Result<ContainerExitResult, String>;
    async fn stop_and_remove(&self, container_id: &str) -> Result<(), String>;
}

/// Mock runtime for unit testing without a live Docker Engine.
#[derive(Debug, Clone, Default)]
pub struct MockWorkloadRuntime {
    pub available: bool,
    pub images: Arc<Mutex<HashMap<String, String>>>,
    pub simulated_exit_code: i64,
    pub simulated_delay_ms: u64,
    pub simulated_logs: String,
    pub stopped_containers: Arc<Mutex<Vec<String>>>,
}

impl MockWorkloadRuntime {
    pub fn new(available: bool) -> Self {
        Self {
            available,
            images: Arc::new(Mutex::new(HashMap::new())),
            simulated_exit_code: 0,
            simulated_delay_ms: 10,
            simulated_logs: "Matrix Multiplication Result: [[19, 22], [43, 50]]\n".to_string(),
            stopped_containers: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl WorkloadRuntime for MockWorkloadRuntime {
    async fn check_availability(&self) -> Result<DockerEngineInfo, String> {
        if !self.available {
            return Err("Docker Engine is not available".to_string());
        }
        Ok(DockerEngineInfo {
            version: "29.10.2-mock".to_string(),
            os_type: "linux".to_string(),
            architecture: "x86_64".to_string(),
        })
    }

    async fn image_exists(&self, image_ref: &str) -> Result<bool, String> {
        let imgs = self.images.lock().await;
        Ok(imgs.contains_key(image_ref))
    }

    async fn verify_image_digest(
        &self,
        image_ref: &str,
        expected_digest: &str,
    ) -> Result<bool, String> {
        let imgs = self.images.lock().await;
        Ok(imgs
            .get(image_ref)
            .map(|d| d == expected_digest)
            .unwrap_or(false))
    }

    async fn load_image_archive(&self, _tar_path: &PathBuf) -> Result<(), String> {
        Ok(())
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<String, String> {
        if !self.available {
            return Err("Docker Engine is not available".to_string());
        }
        Ok(format!("mock-ctr-{}", spec.job_id))
    }

    async fn wait_and_collect(
        &self,
        container_id: &str,
        timeout: Duration,
    ) -> Result<ContainerExitResult, String> {
        let delay = Duration::from_millis(self.simulated_delay_ms);
        if delay > timeout {
            tokio::time::sleep(timeout).await;
            self.stop_and_remove(container_id).await?;
            return Ok(ContainerExitResult {
                container_id: container_id.to_string(),
                exit_code: -1,
                duration_ms: timeout.as_millis() as u64,
                timed_out: true,
                logs: "Container timed out".to_string(),
            });
        }
        tokio::time::sleep(delay).await;
        Ok(ContainerExitResult {
            container_id: container_id.to_string(),
            exit_code: self.simulated_exit_code,
            duration_ms: self.simulated_delay_ms,
            timed_out: false,
            logs: self.simulated_logs.clone(),
        })
    }

    async fn stop_and_remove(&self, container_id: &str) -> Result<(), String> {
        let mut stopped = self.stopped_containers.lock().await;
        stopped.push(container_id.to_string());
        Ok(())
    }
}
