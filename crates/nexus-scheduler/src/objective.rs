use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectiveWeights {
    /// Weight for completion latency (L)
    pub alpha_latency: f64,
    /// Weight for estimated energy consumption (E)
    pub beta_energy: f64,
    /// Weight for computational/resource cost (C)
    pub gamma_cost: f64,
    /// Weight for deadline violation risk (R)
    pub delta_risk: f64,
}

impl Default for ObjectiveWeights {
    fn default() -> Self {
        Self {
            alpha_latency: 0.7,
            beta_energy: 0.0,
            gamma_cost: 0.2,
            delta_risk: 0.1,
        }
    }
}

impl ObjectiveWeights {
    pub fn validate(&self) -> Result<(), String> {
        if self.alpha_latency < 0.0
            || self.beta_energy < 0.0
            || self.gamma_cost < 0.0
            || self.delta_risk < 0.0
        {
            return Err("Objective weights must be non-negative".to_string());
        }
        let sum = self.alpha_latency + self.beta_energy + self.gamma_cost + self.delta_risk;
        if sum <= 0.0 {
            return Err("Sum of objective weights must be greater than 0".to_string());
        }
        Ok(())
    }

    /// Normalizes each metric to [0, 1] across candidates and computes J = αL + βE + γC + δR.
    pub fn score_normalized(&self, metrics: &[ObjectiveMetrics]) -> Vec<f64> {
        if metrics.is_empty() {
            return Vec::new();
        }
        let norm = |vals: Vec<f64>| -> Vec<f64> {
            let min = vals.iter().cloned().fold(f64::INFINITY, f64::min);
            let max = vals.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            let span = max - min;
            if span <= f64::EPSILON {
                vec![0.0; vals.len()]
            } else {
                vals.into_iter().map(|v| (v - min) / span).collect()
            }
        };

        let l = norm(metrics.iter().map(|m| m.latency_ms).collect());
        let e = norm(metrics.iter().map(|m| m.energy_j).collect());
        let c = norm(metrics.iter().map(|m| m.resource_cost).collect());
        let r = norm(metrics.iter().map(|m| m.deadline_risk).collect());

        (0..metrics.len())
            .map(|i| {
                self.alpha_latency * l[i]
                    + self.beta_energy * e[i]
                    + self.gamma_cost * c[i]
                    + self.delta_risk * r[i]
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
pub struct ObjectiveMetrics {
    pub latency_ms: f64,
    pub energy_j: f64,
    pub resource_cost: f64,
    pub deadline_risk: f64,
}
