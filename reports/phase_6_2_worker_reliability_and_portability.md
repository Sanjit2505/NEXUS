# NEXUS Phase 6.2 — Worker Reliability & Windows Executable Portability

## 1. `VCRUNTIME140.dll` Root Cause & Linking Strategy

- **Root Cause:** Rust's default `x86_64-pc-windows-msvc` target dynamically links the Microsoft Visual C++ Runtime (`VCRUNTIME140.dll` and `api-ms-win-crt-*.dll`). On a clean Windows 10/11 machine without the VC++ Redistributable installed, launching `worker.exe` fails with `VCRUNTIME140.dll was not found`.
- **Dependency Responsible:** The MSVC C runtime (`vcruntime.lib` / `msvcrt.lib`) linked by `rustc` for `x86_64-pc-windows-msvc`. `nexus-worker` has **no** ONNX Runtime (`ort`) or Python dependency.
- **Selected Strategy:** Build `nexus-worker` with `-C target-feature=+crt-static` (`RUSTFLAGS="-C target-feature=+crt-static" cargo build --release -p nexus-worker`).
  - Verified with `dumpbin /dependents`: `VCRUNTIME140.dll` and `api-ms-win-crt-*.dll` are completely eliminated.
  - Remaining imports are strictly standard Windows OS system DLLs: `bcryptprimitives.dll`, `kernel32.dll`, `ws2_32.dll`, `api-ms-win-core-synch-l1-2-0.dll`, `oleaut32.dll`, `advapi32.dll`, `ntdll.dll`, `pdh.dll`, `powrprof.dll`, `psapi.dll`, `shell32.dll`.
  - Workspace-wide `.cargo/config.toml` was intentionally **not** modified so `nexus-master` (which links `ort-sys`) retains its tested dynamic CRT configuration.

## 2. Portable Worker Release Package

Created `D:\nexus\release\worker\`:
- `D:\nexus\release\worker\nexus-worker.exe` (statically-linked release binary)
- `D:\nexus\release\worker\README.md` (CLI flags, environment variables, Docker requirement, graceful shutdown)

No Rust, Cargo, Python, Visual Studio, or VC++ Redistributable is required on the target worker machine. Docker Desktop / Docker Engine is required only when executing Docker container workloads.

## 3. Worker Reliability & Windows `.exe` Workload Audit

- **Graceful Shutdown Fix:** Added `tokio::signal::ctrl_c()` handling to the session loop and reconnect backoff in `D:\nexus\crates\nexus-worker\src\main.rs` so `Ctrl+C` cleanly exits the worker.
- **Reconnection & Resource Cleanup:** Verified exponential backoff reconnection (`3s` up to `30s`), `WorkerAssignmentHandler` resource release after execution (`test_worker_resource_release_after_execution` passed), and SHA-256 integrity verification during transfer.
- **Windows `.exe` Workload Support (Current Limitation):** `nexus-worker` and `nexus-container-runtime` currently implement `DockerRuntime` (and `MockWorkloadRuntime` for tests) only. There is no native Windows `.exe` process-execution runtime (`NativeProcessRuntime`) yet; user-submitted workloads must be packaged as Docker containers.

## 4. Verification & Portability Results

- `D:\nexus\release\worker\nexus-worker.exe --help` — **passed** on development laptop.
- `cargo fmt --manifest-path D:\nexus\Cargo.toml --all -- --check` — **passed** (exit code 0)
- `cargo test --manifest-path D:\nexus\Cargo.toml --workspace` — **passed** (exit code 0; `ai_meta_tests`: 1/1, `assignment_tests`: 9/9, `cluster_tests`: 4/4, `worker_tests`: 1/1, `simulator_tests`: 12/12, `runtime_tests`: 4/4)
- `cargo build --manifest-path D:\nexus\Cargo.toml --workspace` — **passed** (exit code 0)
- `cargo build --manifest-path D:\nexus\Cargo.toml --release --workspace` — **passed** (exit code 0)
- **Limitation:** A separate clean Windows 10 VM / remote worker laptop was not directly accessible from this session; static CRT elimination was verified via `dumpbin /dependents`.
