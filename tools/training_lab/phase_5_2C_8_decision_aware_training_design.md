# NEXUS Phase 5.2C.8 — Decision-Aware Meta-Scheduler Training Design

## 1. Candidate Loss Formulations

Let $y \in [0, 1]^5$ be the true per-scenario normalized objective scores and $\hat{y} \in \mathbb{R}^5$ be the network's predicted scores (lower is better).

### A. Baseline: Pointwise Huber Loss
$$\mathcal{L}_{\text{Huber}}(\hat{y}, y) = \frac{1}{5} \sum_{k=1}^{5} \text{Huber}_\delta(\hat{y}_k - y_k)$$
- **Pros:** Calibrated score predictions (low MAE/MSE).
- **Cons:** Ignores relative ordering between algorithms; small calibration errors flip $\arg\min_k \hat{y}_k$.

### B. Pairwise Margin Ranking Loss (Tie-Masked)
For every ordered pair $(i, j)$ in a scenario where $y_j - y_i > \epsilon$ (i.e. $i$ strictly beats $j$, with $\epsilon = 10^{-6}$ so **tied pairs are masked out** with zero gradient):
$$\mathcal{L}_{\text{rank}}(\hat{y}, y) = \frac{1}{|P|} \sum_{(i, j) \in P} w_{ij} \cdot \max\left(0,\; (\hat{y}_i - \hat{y}_j) + m\right)$$
where $m > 0$ is the margin (e.g. $m = 0.05$) and $w_{ij} = (y_j - y_i)$ weights each pair by its **regret gap** so large-regret mistakes are penalized more heavily than near-ties!

### C. Hybrid Regression + Regret-Weighted Ranking Loss (Recommended)
$$\mathcal{L}_{\text{hybrid}}(\hat{y}, y) = \lambda_{\text{reg}} \mathcal{L}_{\text{Huber}}(\hat{y}, y) + \lambda_{\text{rank}} \mathcal{L}_{\text{rank}}(\hat{y}, y)$$
- Preserves score calibration via $\mathcal{L}_{\text{Huber}}$ while directly optimizing $\arg\min$ decision boundaries on non-tied pairs via $\mathcal{L}_{\text{rank}}$.
- Tied scenarios ($P = \emptyset$) still receive clean $\mathcal{L}_{\text{Huber}}$ supervision toward $[0,0,0,0,0]$ without arbitrary tie-breaking.

## 2. Model Selection & Untouched Final Evaluation Set
- **Model Selection:** Tune $(\lambda_{\text{reg}}, \lambda_{\text{rank}}, m)$ strictly using `validation.csv` regret & unique-winner accuracy (never `test.csv`).
- **Untouched Holdout Set:** Because `artifacts_v3/test.csv` has already been inspected in Phases 5.2C.6–5.2C.7, generate a **fresh, untouched `test_holdout_v3`** using `nexus-sim --nexus-v3 --seed 999` (disjoint task windows `offset >= 60_000`) for the final unbiased evaluation.

## 3. Recommended Controlled Experiment
Compare **Baseline Huber** vs **Hybrid ($\lambda_{\text{reg}}=1.0, \lambda_{\text{rank}}=2.0, m=0.05$)** across seeds `[42, 123, 2026]` on `artifacts_v3`, reporting validation regret, unique-winner accuracy, and final untouched holdout regret against Ridge.
