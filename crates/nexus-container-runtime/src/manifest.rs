use std::collections::HashSet;
use std::path::{Component, Path};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContainerWorkloadManifest {
    pub workload_id: String,
    pub workload_version: String,
    pub image_name: String,
    pub image_tag: String,
    pub image_digest: String,
    pub supported_operating_systems: Vec<String>,
    pub supported_architectures: Vec<String>,
    pub cpu_cores_required: u32,
    pub ram_mb_required: u64,
    pub gpu_required: Option<String>,
    pub entrypoint: Option<Vec<String>>,
    pub command_args: Vec<String>,
    pub env_vars: Vec<String>,
    pub input_dir: String,
    pub output_dir: String,
    pub execution_timeout_secs: u64,
}

impl ContainerWorkloadManifest {
    pub fn image_ref(&self) -> String {
        format!("{}:{}", self.image_name, self.image_tag)
    }

    /// Validates the manifest against security and resource rules.
    pub fn validate(&self, allowed_images: Option<&HashSet<String>>) -> Result<(), String> {
        if self.workload_id.trim().is_empty() {
            return Err("workload_id must not be empty".to_string());
        }
        if self.workload_version.trim().is_empty() {
            return Err("workload_version must not be empty".to_string());
        }
        if self.image_name.trim().is_empty() || self.image_tag.trim().is_empty() {
            return Err("image_name and image_tag must not be empty".to_string());
        }
        if !self.image_digest.starts_with("sha256:") || self.image_digest.len() < 15 {
            return Err(format!(
                "Invalid image_digest '{}': must be a sha256:<hex> digest",
                self.image_digest
            ));
        }
        if let Some(allowlist) = allowed_images {
            let full_ref = self.image_ref();
            if !allowlist.contains(&full_ref) && !allowlist.contains(&self.image_name) {
                return Err(format!(
                    "Image '{}' is not in the approved image allowlist",
                    full_ref
                ));
            }
        }
        if self.cpu_cores_required == 0 {
            return Err("cpu_cores_required must be greater than 0".to_string());
        }
        if self.ram_mb_required == 0 {
            return Err("ram_mb_required must be greater than 0".to_string());
        }
        if self.execution_timeout_secs == 0 {
            return Err("execution_timeout_secs must be greater than 0".to_string());
        }
        validate_safe_container_path(&self.input_dir, "input_dir")?;
        validate_safe_container_path(&self.output_dir, "output_dir")?;

        for env in &self.env_vars {
            if !env.contains('=') || env.starts_with('=') {
                return Err(format!("Invalid environment variable entry: '{}'", env));
            }
            let key = env.split('=').next().unwrap_or("");
            if key.eq_ignore_ascii_case("DOCKER_HOST") || key.eq_ignore_ascii_case("LD_PRELOAD") {
                return Err(format!("Forbidden environment variable key: '{}'", key));
            }
        }

        Ok(())
    }
}

fn validate_safe_container_path(raw: &str, field: &str) -> Result<(), String> {
    if raw.trim().is_empty() {
        return Err(format!("{} must not be empty", field));
    }
    if raw.contains("..") {
        return Err(format!("{} must not contain '..': '{}'", field, raw));
    }
    let p = Path::new(raw);
    for comp in p.components() {
        if matches!(comp, Component::ParentDir) {
            return Err(format!("{} contains parent traversal: '{}'", field, raw));
        }
    }
    if raw == "/var/run/docker.sock" || raw.contains("docker.sock") {
        return Err(format!("{} must not reference docker.sock", field));
    }
    Ok(())
}
