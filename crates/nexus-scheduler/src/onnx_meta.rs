use std::path::Path;
use std::sync::Mutex;

use ort::session::Session;
use ort::value::Tensor;
use serde::Deserialize;

pub const ALGORITHMS: [&str; 5] = ["fcfs", "round-robin", "min-min", "max-min", "heft"];

#[derive(Debug, Clone, Deserialize)]
pub struct ScalerConfig {
    pub features: Vec<String>,
    pub mean: Vec<f32>,
    pub std: Vec<f32>,
}

pub struct OnnxMetaScheduler {
    session: Mutex<Session>,
    scaler: ScalerConfig,
}

impl OnnxMetaScheduler {
    pub fn load(
        model_path: impl AsRef<Path>,
        scaler_path: impl AsRef<Path>,
    ) -> Result<Self, String> {
        let model_path = model_path.as_ref();
        let scaler_path = scaler_path.as_ref();
        if !model_path.exists() {
            return Err(format!("ONNX model not found: {}", model_path.display()));
        }
        if !scaler_path.exists() {
            return Err(format!("Scaler not found: {}", scaler_path.display()));
        }

        let scaler_raw = std::fs::read_to_string(scaler_path).map_err(|e| e.to_string())?;
        let scaler: ScalerConfig =
            serde_json::from_str(&scaler_raw).map_err(|e| format!("Invalid scaler JSON: {}", e))?;
        if scaler.mean.len() != 18 || scaler.std.len() != 18 {
            return Err(format!(
                "Expected 18 scaler features, got mean={} std={}",
                scaler.mean.len(),
                scaler.std.len()
            ));
        }
        if scaler.std.iter().any(|&s| s == 0.0 || !s.is_finite()) {
            return Err("Scaler std contains zero or non-finite value".to_string());
        }

        let env = ort::init().build().map_err(|e| e.to_string())?;
        let session = Session::builder(&env)
            .map_err(|e| e.to_string())?
            .commit_from_file(model_path)
            .map_err(|e| format!("Failed to load ONNX model: {}", e))?;

        Ok(Self {
            session: Mutex::new(session),
            scaler,
        })
    }

    pub fn scale_features(&self, raw: &[f32; 18]) -> [f32; 18] {
        let mut out = [0.0_f32; 18];
        for i in 0..18 {
            out[i] = (raw[i] - self.scaler.mean[i]) / self.scaler.std[i];
        }
        out
    }

    pub fn predict_scores(&self, raw: &[f32; 18]) -> Result<[f32; 5], String> {
        let scaled = self.scale_features(raw);
        let input_tensor = Tensor::from_array(([1usize, 18], scaled.to_vec()))
            .map_err(|e| format!("Failed to build input tensor: {}", e))?;

        let mut session = self.session.lock().map_err(|e| e.to_string())?;
        let outputs = session
            .run(ort::inputs!["features" => input_tensor])
            .map_err(|e| format!("ONNX inference failed: {}", e))?;

        let (shape, data) = outputs["scores"]
            .try_extract_tensor::<f32>()
            .map_err(|e| format!("Failed to extract output tensor: {}", e))?;

        if shape.len() != 2 || shape[0] != 1 || shape[1] != 5 || data.len() != 5 {
            return Err(format!("Unexpected output shape: {:?}", shape));
        }

        let mut scores = [0.0_f32; 5];
        for i in 0..5 {
            if !data[i].is_finite() {
                return Err(format!(
                    "Non-finite ONNX output at index {}: {}",
                    i, data[i]
                ));
            }
            scores[i] = data[i];
        }
        Ok(scores)
    }

    pub fn select_algorithm(&self, raw: &[f32; 18]) -> Result<(&'static str, [f32; 5]), String> {
        let scores = self.predict_scores(raw)?;
        let mut best_idx = 0usize;
        for i in 1..5 {
            if scores[i] < scores[best_idx] {
                best_idx = i;
            }
        }
        Ok((ALGORITHMS[best_idx], scores))
    }
}
