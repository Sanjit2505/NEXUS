# NEXUS Phase 6.5C — PostgreSQL to MySQL Migration Audit

## 1. Audit Summary (Read-Only)

`crates/nexus-db` currently uses `sqlx = "0.8"` (`features = ["runtime-tokio", "tls-rustls", "postgres", "migrate", "uuid", "chrono", "json"]`). Switching to MySQL requires **no** changes to `NexusRepository`'s public API or `nexus-master` integration, only internal SQLx pool/query/DDL updates.

---

## 2. PostgreSQL-Specific Items & MySQL Compatibility Plan

| Area | Current PostgreSQL (`0001_init.sql` / `lib.rs`) | MySQL 8.0+ Equivalent |
|---|---|---|
| **SQLx Driver** | `features = ["postgres", ...]` (`PgPool`, `PgPoolOptions`) | `features = ["mysql", ...]` (`MySqlPool`, `MySqlPoolOptions`) — `sqlx-mysql v0.8.6` is already in `Cargo.lock` |
| **UUIDs** | `UUID` column type | `CHAR(36)` (or `BINARY(16)`); `CHAR(36)` with `uuid.to_string()` is human-readable and 100% compatible |
| **Timestamps** | `TIMESTAMPTZ DEFAULT NOW()` | `DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)` (`ON UPDATE CURRENT_TIMESTAMP(6)` for `updated_at`) |
| **Auto-increment** | `BIGSERIAL PRIMARY KEY` | `BIGINT AUTO_INCREMENT PRIMARY KEY` |
| **JSON** | `JSONB NOT NULL DEFAULT '[]'::jsonb` | `JSON NOT NULL` (MySQL does not allow default expressions on `JSON` in older versions; pass JSON from Rust) |
| **Index on TEXT** | `CREATE INDEX idx_jobs_status ON jobs(status)` | MySQL requires bounded `VARCHAR(255)` for indexed/PK string columns (`job_id VARCHAR(128)`, `worker_id VARCHAR(128)`, `email VARCHAR(255)`, `status VARCHAR(32)`, `batch_id VARCHAR(128)`) |
| **Placeholders** | `$1, $2, ...` | `?, ?, ...` |
| **Upsert** | `ON CONFLICT (worker_id) DO UPDATE SET ...` | `ON DUPLICATE KEY UPDATE hostname = VALUES(hostname), ...` |
| **`RETURNING` clause** | `UPDATE jobs ... RETURNING job_id` in `recover_interrupted_jobs()` | MySQL 8.0 does not support `UPDATE ... RETURNING`; run `SELECT job_id FROM jobs WHERE status IN (...)` then `UPDATE jobs SET status = 'QUEUED' WHERE status IN (...)` inside a transaction |
| **Env Var** | `NEXUS_DATABASE_URL` (`postgres://...`) | `NEXUS_DATABASE_URL` (`mysql://user:pass@host:3306/nexus`) |

---

## 3. Recommended Migration Plan

1. **Dependencies (`crates/nexus-db/Cargo.toml`):** Replace `postgres` feature with `mysql` in `sqlx = "0.8"`.
2. **Schema (`crates/nexus-db/migrations/0001_init.sql`):** Convert all 7 tables (`users`, `projects`, `workers`, `jobs`, `scheduling_decisions`, `job_events`, `job_results`) to MySQL 8.0 DDL (`VARCHAR(128)`/`VARCHAR(255)` PKs/indexes, `CHAR(36)` UUIDs, `BIGINT AUTO_INCREMENT`, `DATETIME(6)`, `JSON`).
3. **Repository (`crates/nexus-db/src/lib.rs`):** Switch `PgPool` → `MySqlPool`, `$1..$N` → `?`, `ON CONFLICT` → `ON DUPLICATE KEY UPDATE`, and transactional `SELECT` + `UPDATE` for `recover_interrupted_jobs()`.
4. **Tests (`crates/nexus-db/tests/mysql_tests.rs`):** Update integration test to use `NEXUS_TEST_DATABASE_URL` (`mysql://...`).
5. **Master (`crates/nexus-master/src/main.rs`):** No structural changes needed (`NexusRepository::connect_from_env()` interface remains identical).

---

**Checkpoint:** Read-only audit complete. Awaiting your approval to implement the MySQL migration.
