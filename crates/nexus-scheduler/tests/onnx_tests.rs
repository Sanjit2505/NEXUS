use std::path::Path;

use nexus_scheduler::onnx_meta::{OnnxMetaScheduler, ALGORITHMS};

#[test]
fn test_onnx_missing_file_returns_error() {
    let res = OnnxMetaScheduler::load("nonexistent.onnx", "nonexistent.json");
    assert!(res.is_err());
}

#[test]
fn test_onnx_v4_model_load_scale_and_infer() {
    let model_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\meta_scheduler_v4.onnx");
    let scaler_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\scaler.json");
    if !model_path.exists() || !scaler_path.exists() {
        return;
    }

    let meta = OnnxMetaScheduler::load(model_path, scaler_path).expect("should load v4 ONNX");
    let raw: [f32; 18] = [
        2.0, 1.0, 300.0, 4.0, 32.0, 400.0, 4.0, 350.0, 3000.0, 10.0, 60.0, 600.0, 2.0, 1500.0, 0.2,
        240.0, 18.75, 120.0,
    ];
    let (algo, scores) = meta
        .select_algorithm(&raw)
        .expect("inference should succeed");
    assert!(ALGORITHMS.contains(&algo));
    assert!(scores.iter().all(|s| s.is_finite()));
}

#[test]
fn test_onnx_rust_100_validation_rows() {
    let model_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\meta_scheduler_v4.onnx");
    let scaler_path = Path::new(r"D:\nexus\tools\training_lab\deployment_v4\scaler.json");
    let val_path = Path::new(r"D:\nexus\tools\training_lab\artifacts_v4\validation.csv");
    if !model_path.exists() || !scaler_path.exists() || !val_path.exists() {
        return;
    }

    let meta = OnnxMetaScheduler::load(model_path, scaler_path).unwrap();
    let content = std::fs::read_to_string(val_path).unwrap();
    let mut lines = content.lines();
    let _header = lines.next().unwrap();

    let mut count = 0usize;
    for line in lines.take(100) {
        let cols: Vec<&str> = line.split(',').collect();
        let mut raw = [0.0_f32; 18];
        for i in 0..18 {
            raw[i] = cols[i + 1].parse::<f32>().unwrap();
        }
        let (_algo, scores) = meta.select_algorithm(&raw).unwrap();
        assert!(scores.iter().all(|s| s.is_finite()));
        count += 1;
    }
    assert_eq!(count, 100);
}
