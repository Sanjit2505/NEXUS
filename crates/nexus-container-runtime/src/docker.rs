use std::path::PathBuf;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bollard::container::{
    Config, CreateContainerOptions, LogsOptions, RemoveContainerOptions, StartContainerOptions,
    StopContainerOptions, WaitContainerOptions,
};
use bollard::image::ImportImageOptions;
use bollard::models::HostConfig;
use bollard::Docker;
use futures_util::stream::StreamExt;
use tokio::io::AsyncReadExt;

use crate::runtime::{ContainerExitResult, ContainerSpec, DockerEngineInfo, WorkloadRuntime};

#[derive(Clone)]
pub struct DockerRuntime {
    client: Docker,
}

impl DockerRuntime {
    pub fn connect_local() -> Result<Self, String> {
        let client = Docker::connect_with_local_defaults()
            .map_err(|e| format!("Failed to initialize Docker client: {}", e))?;
        Ok(Self { client })
    }

    pub fn build_host_config(spec: &ContainerSpec) -> HostConfig {
        let input_bind = format!(
            "{}:{}:ro",
            spec.host_input_dir.display(),
            spec.container_input_dir
        );
        let output_bind = format!(
            "{}:{}:rw",
            spec.host_output_dir.display(),
            spec.container_output_dir
        );

        HostConfig {
            cpu_period: Some(100_000),
            cpu_quota: Some((spec.cpu_cores as i64) * 100_000),
            memory: Some((spec.ram_mb as i64) * 1024 * 1024),
            privileged: Some(false),
            network_mode: Some("none".to_string()),
            binds: Some(vec![input_bind, output_bind]),
            ..Default::default()
        }
    }

    async fn collect_logs_internal(&self, container_id: &str) -> String {
        let mut logs_stream = self.client.logs(
            container_id,
            Some(LogsOptions::<String> {
                stdout: true,
                stderr: true,
                ..Default::default()
            }),
        );
        let mut out = String::new();
        while let Some(Ok(chunk)) = logs_stream.next().await {
            out.push_str(&chunk.to_string());
        }
        out
    }
}

#[async_trait]
impl WorkloadRuntime for DockerRuntime {
    async fn check_availability(&self) -> Result<DockerEngineInfo, String> {
        self.client
            .ping()
            .await
            .map_err(|e| format!("Docker Engine unreachable: {}", e))?;
        let ver = self
            .client
            .version()
            .await
            .map_err(|e| format!("Failed to query Docker version: {}", e))?;
        Ok(DockerEngineInfo {
            version: ver.version.unwrap_or_else(|| "unknown".to_string()),
            os_type: ver.os.unwrap_or_else(|| "unknown".to_string()),
            architecture: ver.arch.unwrap_or_else(|| "unknown".to_string()),
        })
    }

    async fn image_exists(&self, image_ref: &str) -> Result<bool, String> {
        match self.client.inspect_image(image_ref).await {
            Ok(_) => Ok(true),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => Ok(false),
            Err(e) => Err(format!("Failed to inspect image '{}': {}", image_ref, e)),
        }
    }

    async fn verify_image_digest(
        &self,
        image_ref: &str,
        expected_digest: &str,
    ) -> Result<bool, String> {
        let info = self
            .client
            .inspect_image(image_ref)
            .await
            .map_err(|e| format!("Failed to inspect image '{}': {}", image_ref, e))?;

        if let Some(id) = &info.id {
            if id == expected_digest {
                return Ok(true);
            }
        }
        if let Some(digests) = &info.repo_digests {
            if digests.iter().any(|d| d.ends_with(expected_digest)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn load_image_archive(&self, tar_path: &PathBuf) -> Result<(), String> {
        let mut file = tokio::fs::File::open(tar_path).await.map_err(|e| {
            format!(
                "Failed to open image archive '{}': {}",
                tar_path.display(),
                e
            )
        })?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .await
            .map_err(|e| format!("Failed to read image archive: {}", e))?;

        let mut stream =
            self.client
                .import_image(ImportImageOptions { quiet: false }, bytes.into(), None);
        while let Some(res) = stream.next().await {
            res.map_err(|e| format!("Failed to import image archive: {}", e))?;
        }
        Ok(())
    }

    async fn create_and_start(&self, spec: &ContainerSpec) -> Result<String, String> {
        let container_name = format!("nexus-{}-{}", spec.job_id, spec.workload_id);
        let host_config = Self::build_host_config(spec);

        let config = Config {
            image: Some(spec.image_ref.clone()),
            entrypoint: spec.entrypoint.clone(),
            cmd: if spec.command_args.is_empty() {
                None
            } else {
                Some(spec.command_args.clone())
            },
            env: if spec.env_vars.is_empty() {
                None
            } else {
                Some(spec.env_vars.clone())
            },
            user: Some("1000:1000".to_string()),
            host_config: Some(host_config),
            ..Default::default()
        };

        let created = self
            .client
            .create_container(
                Some(CreateContainerOptions {
                    name: container_name.as_str(),
                    platform: None,
                }),
                config,
            )
            .await
            .map_err(|e| format!("Failed to create container: {}", e))?;

        self.client
            .start_container(&created.id, None::<StartContainerOptions<String>>)
            .await
            .map_err(|e| format!("Failed to start container '{}': {}", created.id, e))?;

        Ok(created.id)
    }

    async fn wait_and_collect(
        &self,
        container_id: &str,
        timeout: Duration,
    ) -> Result<ContainerExitResult, String> {
        let start = Instant::now();
        let mut wait_stream = self
            .client
            .wait_container(container_id, None::<WaitContainerOptions<String>>);

        let wait_fut = wait_stream.next();
        match tokio::time::timeout(timeout, wait_fut).await {
            Ok(Some(Ok(resp))) => {
                let logs = self.collect_logs_internal(container_id).await;
                Ok(ContainerExitResult {
                    container_id: container_id.to_string(),
                    exit_code: resp.status_code,
                    duration_ms: start.elapsed().as_millis() as u64,
                    timed_out: false,
                    logs,
                })
            }
            Ok(Some(Err(e))) => Err(format!("Container wait error: {}", e)),
            Ok(None) => Err("Container wait stream ended unexpectedly".to_string()),
            Err(_) => {
                let logs = self.collect_logs_internal(container_id).await;
                let _ = self.stop_and_remove(container_id).await;
                Ok(ContainerExitResult {
                    container_id: container_id.to_string(),
                    exit_code: -1,
                    duration_ms: timeout.as_millis() as u64,
                    timed_out: true,
                    logs,
                })
            }
        }
    }

    async fn stop_and_remove(&self, container_id: &str) -> Result<(), String> {
        let _ = self
            .client
            .stop_container(container_id, Some(StopContainerOptions { t: 5 }))
            .await;
        self.client
            .remove_container(
                container_id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
            .map_err(|e| format!("Failed to remove container '{}': {}", container_id, e))?;
        Ok(())
    }
}
