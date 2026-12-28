# NEXUS Android Worker Architecture & Implementation Plan

## 1. Phase 1 — Inspection Findings

### 1.1 Existing Master & Protocol Compatibility
- **Registration (`WorkerRegistration` in `nexus-proto`):** Accepts arbitrary `os_name`, `os_version`, `cpu_brand`, `cpu_cores`, `total_memory_mb`, `available_memory_mb`, `architecture`, `docker_available`, `supported_runtimes`, `agent_version`, and `network_address`. An Android ARM64 worker can register with `os_name = "Android"`, `architecture = "aarch64"`, `docker_available = false`, and `supported_runtimes = ["android-native"]` **without any changes to `nexus.proto` or `nexus-master`**.
- **Heartbeats (`Heartbeat`):** Reports `cpu_usage_percent`, `available_memory_mb`, `disk_free_mb`, `active_jobs`, `active_containers`, and `status`.
  - *Battery & Thermal:* `Heartbeat` does not have dedicated battery/thermal fields. To preserve 100% protocol compatibility, the Android worker will enforce battery/thermal guardrails locally (rejecting new `JobOffer`s or reporting `Draining` status when battery is low or temperature exceeds threshold).
- **Job Assignment, Transfer, Execution & Results:** Uses `SubscribeJobDirectives` (`JobOffer` / `JobAssignment`), `RespondJobOffer`, `AcknowledgeJobAssignment`, `ReportJobExecutionStatus` on gRPC port `50051`, chunked TCP workload download on `50052`, and chunked TCP result upload on `50053`.

### 1.2 Rust Cross-Compilation & Component Reuse
- **Installed Rust targets:** Currently only `x86_64-pc-windows-msvc` is installed. `aarch64-linux-android` must be added via `rustup target add aarch64-linux-android` with Android NDK (`linker = aarch64-linux-android<API>-clang`).
- **Reusable without modification:**
  - `crates/nexus-proto` (gRPC/Protobuf types and Tonic client)
  - `crates/nexus-transfer` (chunked TCP transfer, SHA-256 verification, result upload)
- **Not reusable on Android:**
  - `crates/nexus-container-runtime` (Docker/Bollard dependency; Docker is not available on Android)
  - `crates/nexus-worker` (desktop `sysinfo` + `DockerRuntime` binary)

### 1.3 Hotspot Network Configuration
- The Android phone hosts the Wi-Fi hotspot; both the Windows Master laptop and Windows Slave laptop connect to it.
- The Master binds `--host 0.0.0.0` (ports `50051`, `50052`, `50053`).
- The Android worker connects to the Master's hotspot-assigned IPv4 address (e.g. `10.229.164.141:50051`, or whatever IPv4 the Master receives on the hotspot interface).
- No changes to the phone's hotspot routing or tethering are required.

---

## 2. Phase 2 — Proposed Isolated Implementation (`nexus-android-worker`)

### 2.1 New Directories & Files (Additive Only)
1. `D:\nexus\crates\nexus-android-worker\` (Rust library crate compiled as `cdylib` + `rlib` for `aarch64-linux-android`):
   - `Cargo.toml` — depends on `nexus-proto`, `nexus-transfer`, `tokio`, `tonic`, `jni`, `serde`, `tracing`.
   - `src/lib.rs` — JNI entrypoints (`startWorker`, `stopWorker`, `getStatus`) and Tokio runtime lifecycle.
   - `src/worker_client.rs` — registration, heartbeat loop, `SubscribeJobDirectives`, offer acceptance/rejection, and status reporting.
   - `src/android_runtime.rs` — safe CPU-only workload executor (no arbitrary shell execution; only allowlisted/verified workload binaries or built-in pure-Rust CPU kernels such as `matrix_multiplication`).
   - `src/telemetry.rs` — reads CPU/RAM/disk/battery/thermal state passed from Android Kotlin/JNI.
2. `D:\nexus\android\nexus-android-worker-app\` (Minimal Kotlin Android app):
   - `app/build.gradle.kts`, `AndroidManifest.xml` (`INTERNET`, `ACCESS_NETWORK_STATE`, `FOREGROUND_SERVICE`, `WAKE_LOCK`).
   - `MainActivity.kt` — Master IP input, Start/Stop button, live status log.
   - `NexusWorkerService.kt` — Android Foreground Service keeping the Rust worker alive without interfering with the Wi-Fi hotspot, plus `BatteryManager` / `PowerManager` thermal monitoring.

### 2.2 Existing Files Requiring Changes
- **None** for protocol, master, or Windows worker.
- Optional: `D:\nexus\Cargo.toml` workspace `members` list only if `nexus-android-worker` is built from the workspace root (or it can be kept as a standalone crate with path dependencies to `../../crates/nexus-proto` and `../../crates/nexus-transfer` so `cargo test --workspace` on Windows never needs the Android NDK). **Recommended: standalone crate with path dependencies** to guarantee zero impact on Windows workspace builds.

### 2.3 Security & Android Constraints
- **No arbitrary remote shell execution:** Only allowlisted, SHA-256-verified workloads or built-in Rust CPU kernels are executed.
- **Battery & Thermal Guardrails:** Rejects `JobOffer`s when battery < 20% (and not charging) or thermal status >= `THERMAL_STATUS_SEVERE`.
- **Foreground Service:** Uses a persistent notification so Android does not kill the worker in the background.

### 2.4 Build & Testing Procedure
1. Install `rustup target add aarch64-linux-android` and Android NDK (API 26+).
2. Build `libnexus_android_worker.so` via `cargo ndk -t arm64-v8a build --release`.
3. Build APK with Gradle and install on the Android phone.
4. Start Master on Windows laptop (`.\target\release\nexus-master.exe --host 0.0.0.0 --ai-meta-scheduler`).
5. Enter Master's hotspot IPv4 in the Android app and tap **Start Worker**.
6. Verify Android worker appears `ONLINE` in Master's worker table alongside the Windows slave, submit a supported CPU job, and verify result return.

---

**Checkpoint:** Awaiting your approval of this architecture before creating `crates/nexus-android-worker` or `android/nexus-android-worker-app`.
