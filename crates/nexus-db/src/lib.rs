use std::collections::HashMap;
use std::time::Duration;

use serde_json::Value;
use sqlx::mysql::MySqlPoolOptions;
use sqlx::{MySqlPool, Row};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct NexusRepository {
    pool: MySqlPool,
}

impl NexusRepository {
    /// Connects to MySQL using `database_url` (never logs credentials).
    pub async fn connect(database_url: &str) -> Result<Self, String> {
        let pool = MySqlPoolOptions::new()
            .max_connections(16)
            .acquire_timeout(Duration::from_secs(5))
            .connect(database_url)
            .await
            .map_err(|e| format!("MySQL connection failed: {}", e))?;
        Ok(Self { pool })
    }

    /// Connects using `NEXUS_DATABASE_URL` if set; returns `Ok(None)` if unset.
    pub async fn connect_from_env() -> Result<Option<Self>, String> {
        match std::env::var("NEXUS_DATABASE_URL") {
            Ok(url) if !url.trim().is_empty() => Ok(Some(Self::connect(&url).await?)),
            _ => Ok(None),
        }
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    pub async fn run_migrations(&self) -> Result<(), String> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .map_err(|e| format!("Database migration failed: {}", e))
    }

    pub async fn create_user(
        &self,
        email: &str,
        password_hash: &str,
        role: &str,
    ) -> Result<Uuid, String> {
        let id = Uuid::new_v4();
        sqlx::query("INSERT INTO users (id, email, password_hash, role) VALUES (?, ?, ?, ?)")
            .bind(id.to_string())
            .bind(email)
            .bind(password_hash)
            .bind(role)
            .execute(&self.pool)
            .await
            .map_err(|e| format!("Failed to insert user: {}", e))?;
        Ok(id)
    }

    pub async fn create_project(&self, name: &str, owner_id: Uuid) -> Result<Uuid, String> {
        let id = Uuid::new_v4();
        sqlx::query("INSERT INTO projects (id, name, owner_id) VALUES (?, ?, ?)")
            .bind(id.to_string())
            .bind(name)
            .bind(owner_id.to_string())
            .execute(&self.pool)
            .await
            .map_err(|e| format!("Failed to insert project: {}", e))?;
        Ok(id)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_worker(
        &self,
        worker_id: &str,
        hostname: &str,
        os_name: &str,
        os_version: &str,
        architecture: &str,
        cpu_cores: u32,
        total_memory_mb: u64,
        docker_available: bool,
        supported_runtimes: &[String],
        last_status: &str,
    ) -> Result<(), String> {
        let runtimes_json =
            serde_json::to_value(supported_runtimes).unwrap_or(Value::Array(vec![]));
        sqlx::query(
            r#"
            INSERT INTO workers (
                worker_id, hostname, os_name, os_version, architecture,
                cpu_cores, total_memory_mb, docker_available, supported_runtimes,
                last_status, last_seen_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP(6))
            ON DUPLICATE KEY UPDATE
                hostname = VALUES(hostname),
                os_name = VALUES(os_name),
                os_version = VALUES(os_version),
                architecture = VALUES(architecture),
                cpu_cores = VALUES(cpu_cores),
                total_memory_mb = VALUES(total_memory_mb),
                docker_available = VALUES(docker_available),
                supported_runtimes = VALUES(supported_runtimes),
                last_status = VALUES(last_status),
                last_seen_at = CURRENT_TIMESTAMP(6)
            "#,
        )
        .bind(worker_id)
        .bind(hostname)
        .bind(os_name)
        .bind(os_version)
        .bind(architecture)
        .bind(cpu_cores as i32)
        .bind(total_memory_mb as i64)
        .bind(docker_available)
        .bind(runtimes_json)
        .bind(last_status)
        .execute(&self.pool)
        .await
        .map_err(|e| format!("Failed to upsert worker '{}': {}", worker_id, e))?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn insert_job(
        &self,
        job_id: &str,
        batch_id: Option<&str>,
        workload_id: &str,
        job_name: &str,
        description: &str,
        priority: u32,
        cpu_cores_required: u32,
        ram_mb_required: u64,
        command_args: &[String],
        env_overrides: &HashMap<String, String>,
        parent_job_ids: &[String],
        status: &str,
    ) -> Result<(), String> {
        let args_json = serde_json::to_value(command_args).unwrap_or(Value::Array(vec![]));
        let env_json =
            serde_json::to_value(env_overrides).unwrap_or(Value::Object(Default::default()));
        let parents_json = serde_json::to_value(parent_job_ids).unwrap_or(Value::Array(vec![]));
        sqlx::query(
            r#"
            INSERT INTO jobs (
                job_id, batch_id, workload_id, job_name, description, priority,
                cpu_cores_required, ram_mb_required, command_args, env_overrides,
                parent_job_ids, status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(job_id)
        .bind(batch_id)
        .bind(workload_id)
        .bind(job_name)
        .bind(description)
        .bind(priority as i32)
        .bind(cpu_cores_required as i32)
        .bind(ram_mb_required as i64)
        .bind(args_json)
        .bind(env_json)
        .bind(parents_json)
        .bind(status)
        .execute(&self.pool)
        .await
        .map_err(|e| format!("Failed to insert job '{}': {}", job_id, e))?;
        Ok(())
    }

    pub async fn update_job_status(
        &self,
        job_id: &str,
        to_status: &str,
        assigned_worker_id: Option<&str>,
        container_id: Option<&str>,
        last_exit_code: Option<i64>,
        failure_reason: Option<&str>,
    ) -> Result<(), String> {
        sqlx::query(
            r#"
            UPDATE jobs SET
                status = ?,
                assigned_worker_id = COALESCE(?, assigned_worker_id),
                container_id = COALESCE(?, container_id),
                last_exit_code = COALESCE(?, last_exit_code),
                failure_reason = COALESCE(?, failure_reason),
                updated_at = CURRENT_TIMESTAMP(6)
            WHERE job_id = ?
            "#,
        )
        .bind(to_status)
        .bind(assigned_worker_id)
        .bind(container_id)
        .bind(last_exit_code.map(|c| c as i32))
        .bind(failure_reason)
        .bind(job_id)
        .execute(&self.pool)
        .await
        .map_err(|e| format!("Failed to update job '{}': {}", job_id, e))?;
        Ok(())
    }

    pub async fn record_scheduling_decision(
        &self,
        job_id: &str,
        worker_id: Option<&str>,
        algorithm: &str,
        ai_model_version: Option<&str>,
        predicted_scores: Option<&[f32]>,
    ) -> Result<(), String> {
        let scores_json = predicted_scores.map(|s| serde_json::to_value(s).unwrap_or(Value::Null));
        sqlx::query(
            r#"
            INSERT INTO scheduling_decisions (job_id, worker_id, algorithm, ai_model_version, predicted_scores)
            VALUES (?, ?, ?, ?, ?)
            "#,
        )
        .bind(job_id)
        .bind(worker_id)
        .bind(algorithm)
        .bind(ai_model_version)
        .bind(scores_json)
        .execute(&self.pool)
        .await
        .map_err(|e| format!("Failed to record scheduling decision: {}", e))?;
        Ok(())
    }

    pub async fn record_job_event(
        &self,
        job_id: &str,
        from_status: Option<&str>,
        to_status: &str,
        worker_id: Option<&str>,
        message: Option<&str>,
    ) -> Result<(), String> {
        sqlx::query(
            "INSERT INTO job_events (job_id, from_status, to_status, worker_id, message) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(job_id)
        .bind(from_status)
        .bind(to_status)
        .bind(worker_id)
        .bind(message)
        .execute(&self.pool)
        .await
        .map_err(|e| format!("Failed to record job event: {}", e))?;
        Ok(())
    }

    pub async fn record_job_result(
        &self,
        job_id: &str,
        worker_id: &str,
        relative_path: &str,
        storage_path: &str,
        sha256: &str,
        size_bytes: u64,
    ) -> Result<(), String> {
        sqlx::query(
            r#"
            INSERT INTO job_results (job_id, worker_id, relative_path, storage_path, sha256, size_bytes)
            VALUES (?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(job_id)
        .bind(worker_id)
        .bind(relative_path)
        .bind(storage_path)
        .bind(sha256)
        .bind(size_bytes as i64)
        .execute(&self.pool)
        .await
        .map_err(|e| format!("Failed to record job result: {}", e))?;
        Ok(())
    }

    /// Reconciles interrupted non-terminal jobs back to QUEUED on master restart
    /// using a transaction with `FOR UPDATE` row locking to prevent concurrent races.
    pub async fn recover_interrupted_jobs(&self) -> Result<Vec<String>, String> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| format!("Failed to begin recovery transaction: {}", e))?;

        let rows = sqlx::query(
            r#"
            SELECT job_id FROM jobs
            WHERE status IN ('OFFERED', 'ASSIGNED', 'TRANSFERRING', 'READY', 'STARTING', 'RUNNING', 'COLLECTING_RESULTS')
            FOR UPDATE
            "#,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| format!("Failed to lock interrupted jobs: {}", e))?;

        let recovered: Vec<String> = rows.into_iter().map(|r| r.get("job_id")).collect();

        if !recovered.is_empty() {
            sqlx::query(
                r#"
                UPDATE jobs
                SET status = 'QUEUED', updated_at = CURRENT_TIMESTAMP(6)
                WHERE status IN ('OFFERED', 'ASSIGNED', 'TRANSFERRING', 'READY', 'STARTING', 'RUNNING', 'COLLECTING_RESULTS')
                "#,
            )
            .execute(&mut *tx)
            .await
            .map_err(|e| format!("Failed to update interrupted jobs: {}", e))?;

            for jid in &recovered {
                sqlx::query(
                    "INSERT INTO job_events (job_id, from_status, to_status, worker_id, message) VALUES (?, NULL, 'QUEUED', NULL, ?)",
                )
                .bind(jid)
                .bind("Recovered interrupted job on master restart")
                .execute(&mut *tx)
                .await
                .map_err(|e| format!("Failed to record recovery event: {}", e))?;
            }
        }

        tx.commit()
            .await
            .map_err(|e| format!("Failed to commit recovery transaction: {}", e))?;

        Ok(recovered)
    }
}
