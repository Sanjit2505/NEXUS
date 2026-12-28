"""Phase 5.2B: GPU-Only Multi-Output Regression Meta-Scheduler Training."""

import argparse
import csv
import json
import time
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

ALGORITHMS = ["fcfs", "round-robin", "min-min", "max-min", "heft"]
TARGET_COLS = ["score_fcfs", "score_round_robin", "score_min_min", "score_max_min", "score_heft"]


class MetaSchedulerMLP(nn.Module):
    def __init__(self, input_dim: int = 18, hidden_dims: Tuple[int, int] = (64, 32), output_dim: int = 5):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(input_dim, hidden_dims[0]),
            nn.ReLU(),
            nn.Dropout(0.15),
            nn.Linear(hidden_dims[0], hidden_dims[1]),
            nn.ReLU(),
            nn.Dropout(0.10),
            nn.Linear(hidden_dims[1], output_dim),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x)


def load_split(csv_path: Path, feat_cols: List[str], mean: np.ndarray, std: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    xs, ys = [], []
    with open(csv_path, "r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            xs.append([float(row[c]) for c in feat_cols])
            ys.append([float(row[c]) for c in TARGET_COLS])
    x_arr = (np.array(xs, dtype=np.float32) - mean) / std
    y_arr = np.array(ys, dtype=np.float32)
    return x_arr, y_arr


def evaluate_predictions(y_true: np.ndarray, y_pred: np.ndarray) -> Dict[str, float]:
    mae = float(np.mean(np.abs(y_true - y_pred)))
    mse = float(np.mean((y_true - y_pred) ** 2))
    chosen = np.argmin(y_pred, axis=1)
    oracle_best = np.min(y_true, axis=1)
    chosen_actual = y_true[np.arange(len(y_true)), chosen]
    regret = float(np.mean(chosen_actual - oracle_best))
    oracle_acc = float(np.mean(np.abs(chosen_actual - oracle_best) < 1e-6))
    return {
        "mae": round(mae, 6),
        "mse": round(mse, 6),
        "mean_actual_j": round(float(np.mean(chosen_actual)), 6),
        "mean_regret": round(regret, 6),
        "oracle_match_acc": round(oracle_acc, 4),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="NEXUS Phase 5.2B GPU-Only Meta-Scheduler Trainer")
    parser.add_argument("--device", default="cuda", choices=["cuda", "cuda:0"])
    parser.add_argument("--epochs", type=int, default=100)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--lr", type=float, default=1e-3)
    parser.add_argument("--patience", type=int, default=15)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--artifacts-dir", default=r"D:\nexus\tools\training_lab\artifacts")
    args = parser.parse_args()

    # Strict GPU enforcement — never fall back to CPU
    if not torch.cuda.is_available():
        raise RuntimeError("CUDA is unavailable! Refusing to fall back to CPU.")
    device = torch.device("cuda:0")
    gpu_name = torch.cuda.get_device_name(0)
    free_vram_mb = torch.cuda.mem_get_info(0)[0] / (1024 * 1024)
    print(f"Using GPU: {gpu_name} (cuda:0) | Free VRAM: {free_vram_mb:.1f} MB")

    torch.manual_seed(args.seed)
    torch.cuda.manual_seed_all(args.seed)

    art = Path(args.artifacts_dir)
    scaler = json.loads((art / "scaler.json").read_text(encoding="utf-8"))
    feat_cols = scaler["features"]
    mean = np.array(scaler["mean"], dtype=np.float32)
    std = np.array(scaler["std"], dtype=np.float32)

    x_train, y_train = load_split(art / "train.csv", feat_cols, mean, std)
    x_val, y_val = load_split(art / "validation.csv", feat_cols, mean, std)
    x_test, y_test = load_split(art / "test.csv", feat_cols, mean, std)

    # Baselines on test split
    always_heft = np.zeros_like(y_test)
    always_heft[:, 4] = -1.0  # force argmin -> heft (index 4)
    always_minmin = np.zeros_like(y_test)
    always_minmin[:, 2] = -1.0  # force argmin -> min-min (index 2)

    # Ridge regression baseline (closed-form on CPU)
    x_tr_b = np.hstack([x_train, np.ones((len(x_train), 1), dtype=np.float32)])
    x_te_b = np.hstack([x_test, np.ones((len(x_test), 1), dtype=np.float32)])
    w_ridge = np.linalg.solve(x_tr_b.T @ x_tr_b + 1.0 * np.eye(x_tr_b.shape[1]), x_tr_b.T @ y_train)
    y_pred_ridge = x_te_b @ w_ridge

    model = MetaSchedulerMLP(input_dim=len(feat_cols)).to(device)
    assert next(model.parameters()).is_cuda, "Model parameters must be on CUDA!"

    train_loader = DataLoader(
        TensorDataset(torch.tensor(x_train), torch.tensor(y_train)),
        batch_size=args.batch_size,
        shuffle=True,
    )
    val_x_t = torch.tensor(x_val, device=device)
    val_y_t = torch.tensor(y_val, device=device)
    test_x_t = torch.tensor(x_test, device=device)

    criterion = nn.HuberLoss(delta=0.1)
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=1e-4)

    best_val_loss = float("inf")
    best_state = None
    no_improve = 0
    history = []
    t0 = time.time()

    for epoch in range(1, args.epochs + 1):
        model.train()
        tr_loss = 0.0
        for bx, by in train_loader:
            bx, by = bx.to(device), by.to(device)
            optimizer.zero_grad()
            pred = model(bx)
            loss = criterion(pred, by)
            loss.backward()
            optimizer.step()
            tr_loss += loss.item() * len(bx)
        tr_loss /= len(x_train)

        model.eval()
        with torch.no_grad():
            val_loss = criterion(model(val_x_t), val_y_t).item()

        history.append({"epoch": epoch, "train_loss": round(tr_loss, 6), "val_loss": round(val_loss, 6)})
        if val_loss < best_val_loss - 1e-6:
            best_val_loss = val_loss
            best_state = {k: v.cpu().clone() for k, v in model.state_dict().items()}
            no_improve = 0
        else:
            no_improve += 1
            if no_improve >= args.patience:
                print(f"Early stopping at epoch {epoch} (best_val_loss={best_val_loss:.6f})")
                break

    duration_s = round(time.time() - t0, 3)
    peak_vram_mb = round(torch.cuda.max_memory_allocated(0) / (1024 * 1024), 2)

    assert best_state is not None
    torch.save(best_state, art / "meta_scheduler_best.pt")
    model.load_state_dict({k: v.to(device) for k, v in best_state.items()})
    model.eval()
    with torch.no_grad():
        y_pred_nn = model(test_x_t).cpu().numpy()

    results = {
        "device": gpu_name,
        "duration_s": duration_s,
        "peak_vram_mb": peak_vram_mb,
        "seed": args.seed,
        "always_heft": evaluate_predictions(y_test, always_heft),
        "always_min_min": evaluate_predictions(y_test, always_minmin),
        "ridge_baseline": evaluate_predictions(y_test, y_pred_ridge),
        "nn_rtx4050": evaluate_predictions(y_test, y_pred_nn),
    }

    (art / "training_history.json").write_text(json.dumps(history, indent=2))
    (art / "evaluation_metrics.json").write_text(json.dumps(results, indent=2))
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
