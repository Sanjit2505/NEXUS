# NEXUS Phase 6.2.1 — Portable Worker Deployment Validation

## 1. Binary Identity & SHA-256 Verification

| Artifact | SHA-256 | Notes |
|---|---|---|
| `D:\nexus\release\worker\nexus-worker.exe` | `7C9C37F8C10D06DC32EC3491DF1D3E531F262A7A46A48280EFFDDA42CDE07A99` | Static-CRT release build (`-C target-feature=+crt-static`) |
| `D:\nexus\target\release\worker.exe` | `84276DF200EBDCA98DC4A936EAF84ADDA32BCE23630981D7974108264871A246` | Later workspace release build without `+crt-static` |

`D:\nexus\release\worker\nexus-worker.exe` is the static-CRT binary produced by `RUSTFLAGS="-C target-feature=+crt-static" cargo build --release -p nexus-worker`.

## 2. DLL Dependency Inspection (`dumpbin /dependents`)

Inspected `D:\nexus\release\worker\nexus-worker.exe`:
- **No `VCRUNTIME140.dll`**
- **No `api-ms-win-crt-*.dll`** (dynamic MSVC CRT)
- **Remaining OS-only dependencies:**
  - `bcryptprimitives.dll`
  - `kernel32.dll`
  - `ws2_32.dll`
  - `api-ms-win-core-synch-l1-2-0.dll`
  - `oleaut32.dll`
  - `advapi32.dll`
  - `ntdll.dll`
  - `pdh.dll`
  - `powrprof.dll`
  - `psapi.dll`
  - `shell32.dll`

## 3. Package Contents & Startup

`D:\nexus\release\worker\` contains:
- `nexus-worker.exe`
- `README.md`

Exact startup command:
```powershell
.\nexus-worker.exe --master-ip <MASTER_LAN_IP>
```
Optional flags: `--master-port` (`50051`), `--transfer-port` (`50052`), `--result-port` (`50053`), `--worker-id`, `--reconnect-delay-secs` (`3`), `--work-dir` (`nexus_worker_data`).

## 4. Environment & External-Directory Execution

- **OS:** Microsoft Windows 11 Home Single Language (`10.0.26300 N/A Build 26300`)
- **Architecture:** `x64-based PC`
- **Docker:** `Docker version 29.10.2, build 57d3ebd`
- **External directory test (`Push-Location $env:TEMP; D:\nexus\release\worker\nexus-worker.exe --help`):** Exited with code `0` and printed CLI usage cleanly.

## 5. LAN, Master Registration, Heartbeat, and Workload Execution Status

- **Physical LAN / Remote Worker Machine:** **Pending** — a second physical Windows 10/11 laptop was not available to this session, so remote-machine startup logs, LAN registration/heartbeat, and remote Docker workload execution are not claimed here.
- **Workload Runtime Note:** The current worker uses `DockerRuntime` (Docker containers); native Windows `.exe` workload execution is not implemented.
