-- NEXUS Phase 6.5C: Normalized MySQL 8.0+ Persistence Schema (UTC DATETIME(6), CHAR(36) UUIDs)

CREATE TABLE IF NOT EXISTS users (
    id CHAR(36) PRIMARY KEY,
    email VARCHAR(255) NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role VARCHAR(32) NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);

CREATE TABLE IF NOT EXISTS projects (
    id CHAR(36) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    owner_id CHAR(36) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT fk_projects_owner FOREIGN KEY (owner_id) REFERENCES users(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS workers (
    worker_id VARCHAR(128) PRIMARY KEY,
    hostname VARCHAR(255) NOT NULL,
    os_name VARCHAR(64) NOT NULL,
    os_version VARCHAR(64) NOT NULL,
    architecture VARCHAR(64) NOT NULL,
    cpu_cores INTEGER NOT NULL,
    total_memory_mb BIGINT NOT NULL,
    docker_available BOOLEAN NOT NULL,
    supported_runtimes JSON NOT NULL,
    last_status VARCHAR(32) NOT NULL,
    last_seen_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    registered_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);

CREATE TABLE IF NOT EXISTS jobs (
    job_id VARCHAR(128) PRIMARY KEY,
    project_id CHAR(36) NULL,
    batch_id VARCHAR(128) NULL,
    workload_id VARCHAR(128) NOT NULL,
    job_name VARCHAR(255) NOT NULL,
    description TEXT NOT NULL,
    priority INTEGER NOT NULL,
    cpu_cores_required INTEGER NOT NULL,
    ram_mb_required BIGINT NOT NULL,
    command_args JSON NOT NULL,
    env_overrides JSON NOT NULL,
    parent_job_ids JSON NOT NULL,
    status VARCHAR(32) NOT NULL,
    assigned_worker_id VARCHAR(128) NULL,
    container_id VARCHAR(128) NULL,
    last_exit_code INTEGER NULL,
    failure_reason TEXT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT fk_jobs_project FOREIGN KEY (project_id) REFERENCES projects(id) ON DELETE SET NULL,
    CONSTRAINT fk_jobs_worker FOREIGN KEY (assigned_worker_id) REFERENCES workers(worker_id) ON DELETE SET NULL
);

CREATE INDEX idx_jobs_status ON jobs(status);
CREATE INDEX idx_jobs_batch_id ON jobs(batch_id);

CREATE TABLE IF NOT EXISTS scheduling_decisions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    job_id VARCHAR(128) NOT NULL,
    worker_id VARCHAR(128) NULL,
    algorithm VARCHAR(64) NOT NULL,
    ai_model_version VARCHAR(64) NULL,
    predicted_scores JSON NULL,
    decided_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT fk_sched_job FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS job_events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    job_id VARCHAR(128) NOT NULL,
    from_status VARCHAR(32) NULL,
    to_status VARCHAR(32) NOT NULL,
    worker_id VARCHAR(128) NULL,
    message TEXT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT fk_events_job FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS job_results (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    job_id VARCHAR(128) NOT NULL,
    worker_id VARCHAR(128) NOT NULL,
    relative_path VARCHAR(512) NOT NULL,
    storage_path VARCHAR(1024) NOT NULL,
    sha256 VARCHAR(128) NOT NULL,
    size_bytes BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT fk_results_job FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE
);
