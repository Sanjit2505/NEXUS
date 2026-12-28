# NEXUS Phase 5.2C.21C — Rust ONNX Inference Parity Audit

1. **Resolved `ort` Version:** `ort v2.0.0-rc.15` (`ort-sys v2.0.0-rc.15`) in `Cargo.lock`, with Windows native ONNX Runtime DLLs working cleanly.
2. **Single-Load & Single-Scale Verified:** `OnnxMetaScheduler::load` loads `meta_scheduler_v4.onnx` and `scaler.json` once; `predict_scores` applies `(x - mean) / std` once before `[1, 18]` inference.
3. **100-Row Validation Test (`test_onnx_rust_100_validation_rows`):**
   - `cargo test --manifest-path D:\nexus\Cargo.toml -p nexus-scheduler --test onnx_tests`: **3 passed, 0 failed** (`0.11s`).
   - All 100 `artifacts_v4/validation.csv` rows produced finite `[1, 5]` outputs and valid `argmin` selections without errors.
