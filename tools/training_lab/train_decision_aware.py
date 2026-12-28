"""Phase 5.2C.9: Decision-Aware Meta-Scheduler (Hybrid Huber + Regret-Weighted Ranking Loss)."""

import csv
import json
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Dict, List

import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F
from torch.utils.data import DataLoader, TensorDataset

sys.path.insert(0, r"D:\nexus")
from tools.training_lab.dataset_builder import build_from_manifest
from tools.training_lab.train_meta_scheduler import (
    ALGORITHMS,
    TARGET_COLS,
    MetaSchedulerMLP,
    evaluate_predictions,
    load_split,
)


def hybrid_ranking_loss(
    y_pred: torch.Tensor,
    y_true: torch.Tensor,
    delta: float = 0.1,
    margin: float = 0.05,
    lambda_reg: float = 1.0,
    lambda_rank: float = 2.0,
) -> torch.Tensor:
    huber = F.huber_loss(y_pred, y_true, delta=delta)

    # gap[b, i, j] = y_true[b, j] - y_true[b, i] > 1e-6 means algo i strictly beats algo j
    gap = y_true.unsqueeze(2) - y_true.unsqueeze(1)  # (B, 5, 5): y_true[b, i] - y_true[b, j]
    # Wait: if y_i < y_j, then y_j - y_i > 1e-6!
    gap_ji = y_true.unsqueeze(1) - y_true.unsqueeze(2)  # (B, i, j) = y_j - y_i
    valid_mask = gap_ji > 1e-6

    if not torch.any(valid_mask):
        return lambda_reg * huber

    # We want y_pred_i + margin <= y_pred_j  =>  violation = relu((y_pred_i - y_pred_j) + margin)
    pred_diff = y_pred.unsqueeze(2) - y_pred.unsqueeze(1)  # (B, i, j) = y_pred_i - y_pred_j
    pair_loss = F.relu(pred_diff + margin) * gap_ji
    rank_loss = pair_loss[valid_mask].mean()
    return lambda_reg * huber + lambda_rank * rank_loss


def detailed_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> Dict:
    base = evaluate_predictions(y_true, y_pred)
    ties = [i for i in range(len(y_true)) if np.sum(np.abs(y_true[i] - np.min(y_true[i])) < 1e-6) > 1]
    uniques = [i for i in range(len(y_true)) if i not in ties]
    chosen = np.argmin(y_pred, axis=1)
    u_acc = float(np.mean([abs(y_true[i, chosen[i]] - np.min(y_true[i])) < 1e-6 for i in uniques])) if uniques else 0.0
    t_acc = float(np.mean([abs(y_true[i, chosen[i]] - np.min(y_true[i])) < 1e-6 for i in ties])) if ties else 0.0
    base["unique_acc"] = round(u_acc, 4)
    base["tied_acc"] = round(t_acc, 4)
    base["sel_dist"] = dict(Counter(ALGORITHMS[c] for c in chosen))
    return base


def load_holdout(manifest_path: Path, feat_cols: List[str], mean: np.ndarray, std: np.ndarray):
    art_ho = Path(r"D:\nexus\tools\training_lab\artifacts_holdout_v3")
    if not (art_ho / "train.csv").exists():
        build_from_manifest(manifest_path=manifest_path, out_dir=art_ho)
    xs, ys = [], []
    for fn in ["train.csv", "validation.csv", "test.csv"]:
        with open(art_ho / fn, "r", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                xs.append([float(row[c]) for c in feat_cols])
                ys.append([float(row[c]) for c in TARGET_COLS])
    return (np.array(xs, dtype=np.float32) - mean) / std, np.array(ys, dtype=np.float32)


def run_experiment() -> None:
    if not torch.cuda.is_available():
        raise RuntimeError("CUDA is unavailable! Refusing to fall back to CPU.")
    device = torch.device("cuda:0")
    print(f"Using GPU: {torch.cuda.get_device_name(0)} (cuda:0)")

    art = Path(r"D:\nexus\tools\training_lab\artifacts_v3")
    res_v3 = Path(r"D:\nexus\tools\training_lab\results_v3")
    out_dir = Path(r"D:\nexus\tools\training_lab\results_decision_aware")
    out_dir.mkdir(parents=True, exist_ok=True)

    scaler = json.loads((art / "scaler.json").read_text())
    feat_cols = scaler["features"]
    mean, std = np.array(scaler["mean"], dtype=np.float32), np.array(scaler["std"], dtype=np.float32)

    x_tr, y_tr = load_split(art / "train.csv", feat_cols, mean, std)
    x_val, y_val = load_split(art / "validation.csv", feat_cols, mean, std)
    x_ho, y_ho = load_holdout(
        Path(r"D:\nexus\datasets\external\alibaba_2018\simulation\scenarios_holdout_v3\master_scenario_manifest.json"),
        feat_cols,
        mean,
        std,
    )
    print(f"Splits: train={len(x_tr)}, val={len(x_val)}, untouched_holdout={len(x_ho)}")

    # Ridge baseline
    x_tr_b = np.hstack([x_tr, np.ones((len(x_tr), 1), dtype=np.float32)])
    x_ho_b = np.hstack([x_ho, np.ones((len(x_ho), 1), dtype=np.float32)])
    w_ridge = np.linalg.solve(x_tr_b.T @ x_tr_b + 1.0 * np.eye(x_tr_b.shape[1]), x_tr_b.T @ y_tr)
    ridge_ho = detailed_metrics(y_ho, x_ho_b @ w_ridge)

    fixed_ho = {}
    for idx, name in enumerate(ALGORITHMS):
        p = np.zeros_like(y_ho)
        p[:, idx] = -1.0
        fixed_ho[name] = detailed_metrics(y_ho, p)

    huber_ho_seeds, hybrid_ho_seeds = [], []
    for seed in [42, 123, 2026]:
        # 1. Existing Huber-only checkpoint
        m_hub = MetaSchedulerMLP(input_dim=len(feat_cols)).to(device)
        m_hub.load_state_dict(torch.load(res_v3 / f"meta_scheduler_seed_{seed}.pt", weights_only=True))
        m_hub.eval()
        with torch.no_grad():
            p_hub = m_hub(torch.tensor(x_ho, device=device)).cpu().numpy()
        huber_ho_seeds.append({"seed": seed, **detailed_metrics(y_ho, p_hub)})

        # 2. Train Hybrid Decision-Aware NN
        torch.manual_seed(seed)
        torch.cuda.manual_seed_all(seed)
        model = MetaSchedulerMLP(input_dim=len(feat_cols)).to(device)
        assert next(model.parameters()).is_cuda
        loader = DataLoader(TensorDataset(torch.tensor(x_tr), torch.tensor(y_tr)), batch_size=32, shuffle=True)
        opt = torch.optim.AdamW(model.parameters(), lr=1e-3, weight_decay=1e-4)

        best_val_reg = float("inf")
        best_state = None
        t0 = time.time()
        val_x_t = torch.tensor(x_val, device=device)
        for epoch in range(1, 101):
            model.train()
            for bx, by in loader:
                bx, by = bx.to(device), by.to(device)
                opt.zero_grad()
                loss = hybrid_ranking_loss(model(bx), by)
                loss.backward()
                opt.step()
            model.eval()
            with torch.no_grad():
                v_pred = model(val_x_t).cpu().numpy()
            v_reg = evaluate_predictions(y_val, v_pred)["mean_regret"]
            if v_reg < best_val_reg:
                best_val_reg = v_reg
                best_state = {k: v.cpu().clone() for k, v in model.state_dict().items()}

        dur_s = round(time.time() - t0, 3)
        vram_mb = round(torch.cuda.max_memory_allocated(0) / (1024 * 1024), 2)
        torch.save(best_state, out_dir / f"hybrid_seed_{seed}.pt")
        model.load_state_dict({k: v.to(device) for k, v in best_state.items()})
        model.eval()
        with torch.no_grad():
            p_hyb = model(torch.tensor(x_ho, device=device)).cpu().numpy()
        hybrid_ho_seeds.append({"seed": seed, "val_regret": best_val_reg, "duration_s": dur_s, "vram_mb": vram_mb, **detailed_metrics(y_ho, p_hyb)})

    summary = {"fixed_holdout": fixed_ho, "ridge_holdout": ridge_ho, "huber_nn_holdout": huber_ho_seeds, "hybrid_nn_holdout": hybrid_ho_seeds}
    (out_dir / "experiment_summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    run_experiment()
