"""Real PyTorch training loop with live JSONL telemetry and pause/resume/stop controls."""

import argparse
import json
import subprocess
import time
from pathlib import Path

import numpy as np
import psutil
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

from tools.training_lab.dataset_builder import ALGORITHMS, build_training_dataset
from tools.training_lab.model import StrategySelectionNet


def query_gpu_metrics() -> tuple[float, float]:
    if not torch.cuda.is_available():
        return 0.0, 0.0
    vram_mb = torch.cuda.memory_allocated(0) / (1024 * 1024)
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=utilization.gpu", "--format=csv,noheader,nounits"],
            timeout=1,
            text=True,
        )
        util = float(out.strip().splitlines()[0])
    except Exception:
        util = 0.0
    return util, round(vram_mb, 2)


def compute_confusion_and_prf(y_true: np.ndarray, y_pred: np.ndarray, num_classes: int = 5):
    cm = np.zeros((num_classes, num_classes), dtype=int)
    for t, p in zip(y_true, y_pred):
        cm[t, p] += 1
    precision, recall = [], []
    for c in range(num_classes):
        tp = cm[c, c]
        fp = cm[:, c].sum() - tp
        fn = cm[c, :].sum() - tp
        precision.append(round(float(tp / (tp + fp)) if (tp + fp) > 0 else 0.0, 4))
        recall.append(round(float(tp / (tp + fn)) if (tp + fn) > 0 else 0.0, 4))
    return cm.tolist(), precision, recall


def train(epochs: int = 20, batch_size: int = 64, lr: float = 1e-3, seed: int = 42) -> None:
    torch.manual_seed(seed)
    artifacts = Path(r"D:\nexus\tools\training_lab\artifacts")
    artifacts.mkdir(parents=True, exist_ok=True)

    if not (artifacts / "dataset_splits.npz").exists():
        build_training_dataset(out_dir=artifacts, seed=seed)

    data = np.load(artifacts / "dataset_splits.npz")
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    train_ds = TensorDataset(torch.tensor(data["x_train"]), torch.tensor(data["y_train"]))
    val_x = torch.tensor(data["x_val"]).to(device)
    val_y = torch.tensor(data["y_val"]).to(device)
    train_loader = DataLoader(train_ds, batch_size=batch_size, shuffle=True)

    model = StrategySelectionNet().to(device)
    criterion = nn.CrossEntropyLoss()
    optimizer = torch.optim.AdamW(model.parameters(), lr=lr)
    scheduler = torch.optim.lr_scheduler.StepLR(optimizer, step_size=10, gamma=0.5)

    control_file = artifacts / "control.json"
    control_file.write_text(json.dumps({"state": "running"}))
    metrics_file = artifacts / "metrics.jsonl"
    metrics_file.write_text("")

    (artifacts / "model_config.json").write_text(
        json.dumps({"input_dim": 8, "hidden": [64, 32], "num_classes": 5, "device": str(device), "seed": seed}, indent=2)
    )

    for epoch in range(1, epochs + 1):
        while True:
            ctrl = json.loads(control_file.read_text()).get("state", "running")
            if ctrl == "stopped":
                print("Training stopped by user.")
                return
            if ctrl == "paused":
                time.sleep(0.5)
                continue
            break

        t0 = time.time()
        model.train()
        total_loss = 0.0
        for bx, by in train_loader:
            bx, by = bx.to(device), by.to(device)
            optimizer.zero_grad()
            out = model(bx)
            loss = criterion(out, by)
            loss.backward()
            optimizer.step()
            total_loss += loss.item() * len(bx)
        scheduler.step()

        train_loss = total_loss / len(train_ds)
        model.eval()
        with torch.no_grad():
            val_out = model(val_x)
            val_loss = criterion(val_out, val_y).item()
            preds = val_out.argmax(dim=1).cpu().numpy()
            y_true = val_y.cpu().numpy()
            acc = float((preds == y_true).mean())
            cm, prec, rec = compute_confusion_and_prf(y_true, preds)

        gpu_util, vram_mb = query_gpu_metrics()
        rec_obj = {
            "epoch": epoch,
            "train_loss": round(train_loss, 4),
            "val_loss": round(val_loss, 4),
            "val_acc": round(acc, 4),
            "lr": optimizer.param_groups[0]["lr"],
            "duration_s": round(time.time() - t0, 3),
            "gpu_util_pct": gpu_util,
            "vram_used_mb": vram_mb,
            "cpu_pct": psutil.cpu_percent(),
            "ram_pct": psutil.virtual_memory().percent,
            "precision": prec,
            "recall": rec,
            "confusion_matrix": cm,
        }
        with open(metrics_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec_obj) + "\n")
        print(f"Epoch {epoch:02d}/{epochs} | train_loss={train_loss:.4f} | val_loss={val_loss:.4f} | val_acc={acc:.4f} | device={device}")

    torch.save(model.state_dict(), artifacts / "checkpoint.pt")
    control_file.write_text(json.dumps({"state": "completed"}))

    # Final unseen test evaluation
    test_x = torch.tensor(data["x_test"]).to(device)
    test_y = data["y_test"]
    with torch.no_grad():
        test_preds = model(test_x).argmax(dim=1).cpu().numpy()
        test_acc = float((test_preds == test_y).mean())
    (artifacts / "evaluation_report.json").write_text(
        json.dumps({"test_accuracy": round(test_acc, 4), "test_samples": len(test_y), "algorithms": ALGORITHMS}, indent=2)
    )
    print(f"Training complete! Test accuracy on unseen split: {test_acc:.4f}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--epochs", type=int, default=20)
    args = p.parse_args()
    train(epochs=args.epochs)
