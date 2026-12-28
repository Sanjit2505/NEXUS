# NEXUS Phase 5.2C.17 — ONNX Export & Verification Report

## 1. Exported Artifact
- **Source Checkpoint:** `D:\nexus\tools\training_lab\results_v4\nn_v4_seed_2026.pt`
- **Checkpoint SHA-256:** `f6979e49ac6da84cfd68b70fd25f07e8ac55570a9ae3c375cadbd21b3ed2cf95`
- **ONNX Model:** `D:\nexus\tools\training_lab\deployment_v4\meta_scheduler_v4.onnx` (`14,673` bytes, opset `17`)
- **Deployment Metadata:** `scaler.json`, `label_map.json`, `deployment_manifest.json` in `D:\nexus\tools\training_lab\deployment_v4\`

## 2. Numerical Parity (`validation.csv`, `n = 384`, `test_v4` untouched)
- **Max Absolute Difference:** `1.192e-07`
- **Mean Absolute Difference:** `1.584e-08`
- **Argmin Selection Agreement:** **`1.0` (`100.0%`, `384 / 384`)**
- **Command:** `python D:\nexus\tools\training_lab\export_onnx.py`
