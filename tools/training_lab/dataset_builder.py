"""Phase 5.2A.2: Builds scenario-split training datasets from master_scenario_manifest.json."""

import csv
import json
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List

import numpy as np

ALGORITHMS = ["fcfs", "round-robin", "min-min", "max-min", "heft"]
LABEL_MAP = {name: idx for idx, name in enumerate(ALGORITHMS)}
CONTENTION_MAP = {"Low": 0.0, "Medium": 1.0, "High": 2.0, "Extreme": 3.0}
PROFILE_MAP = {"Homogeneous": 0.0, "Heterogeneous": 1.0}


def build_from_manifest(
    manifest_path: Path = Path(
        r"D:\nexus\datasets\external\alibaba_2018\simulation\scenarios\master_scenario_manifest.json"
    ),
    out_dir: Path = Path(r"D:\nexus\tools\training_lab\artifacts"),
    n_train: int | None = None,
    n_val: int | None = None,
) -> Dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    scenarios: List[Dict[str, Any]] = json.loads(manifest_path.read_text(encoding="utf-8"))

    rows: List[Dict[str, Any]] = []
    seen_ids = set()
    for sc in scenarios:
        cfg = sc["config"]
        sid = cfg["scenario_id"]
        if sid in seen_ids:
            continue
        seen_ids.add(sid)

        scores = sc["scores"]
        psf = sc.get("pre_scheduling_features", {})
        row = {
            "scenario_id": sid,
            "contention_code": CONTENTION_MAP.get(cfg["contention"], 0.0),
            "worker_profile_code": PROFILE_MAP.get(cfg["worker_profile"], 0.0),
            "num_tasks": float(psf.get("num_tasks", cfg["tasks_limit"])),
            "num_workers": float(psf.get("num_workers", cfg["machines_limit"])),
            "total_cpu_capacity": float(psf.get("total_cpu_capacity", 0.0)),
            "total_mem_capacity": float(psf.get("total_mem_capacity", 0.0)),
            "cpu_capacity_std": float(psf.get("cpu_capacity_std", 0.0)),
            "network_mbps_std": float(psf.get("network_mbps_std", 0.0)),
            "total_est_duration_s": float(psf.get("total_est_duration_s", 0.0)),
            "mean_est_duration_s": float(psf.get("mean_est_duration_s", 0.0)),
            "max_est_duration_s": float(psf.get("max_est_duration_s", 0.0)),
            "total_cpu_demand": float(psf.get("total_cpu_demand", 0.0)),
            "mean_cpu_demand": float(psf.get("mean_cpu_demand", 0.0)),
            "total_mem_demand": float(psf.get("total_mem_demand", 0.0)),
            "dep_ratio": float(psf.get("dep_ratio", 0.0)),
            "ready_at_start": float(psf.get("ready_at_start", 0.0)),
            "workload_to_capacity_ratio": float(psf.get("workload_to_capacity_ratio", 0.0)),
            "arrival_span_s": float(psf.get("arrival_span_s", 0.0)),
            "score_fcfs": float(scores.get("fcfs", 0.0)),
            "score_round_robin": float(scores.get("round-robin", 0.0)),
            "score_min_min": float(scores.get("min-min", 0.0)),
            "score_max_min": float(scores.get("max-min", 0.0)),
            "score_heft": float(scores.get("heft", 0.0)),
            "winning_algorithm": sc["winning_algorithm"],
            "label": LABEL_MAP[sc["winning_algorithm"]],
            "winner_margin": float(sc["winner_margin"]),
            "is_tie": bool(sc["is_tie"]),
        }
        rows.append(row)

    n = len(rows)
    split_tr = n_train if n_train is not None else int(n * 0.70)
    split_va = n_val if n_val is not None else int(n * 0.85)
    splits = {
        "train": rows[:split_tr],
        "validation": rows[split_tr:split_va],
        "test": rows[split_va:],
    }

    fieldnames = list(rows[0].keys()) if rows else []
    for split_name, split_rows in splits.items():
        with open(out_dir / f"{split_name}.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(split_rows)

    feat_cols = [
        "contention_code", "worker_profile_code", "num_tasks", "num_workers",
        "total_cpu_capacity", "total_mem_capacity", "cpu_capacity_std", "network_mbps_std",
        "total_est_duration_s", "mean_est_duration_s", "max_est_duration_s",
        "total_cpu_demand", "mean_cpu_demand", "total_mem_demand",
        "dep_ratio", "ready_at_start", "workload_to_capacity_ratio", "arrival_span_s",
    ]
    x_train = np.array([[r[c] for c in feat_cols] for r in splits["train"]], dtype=np.float32)
    mean = x_train.mean(axis=0)
    std = x_train.std(axis=0) + 1e-6

    (out_dir / "scaler.json").write_text(
        json.dumps({"features": feat_cols, "mean": mean.tolist(), "std": std.tolist()}, indent=2)
    )
    (out_dir / "label_map.json").write_text(
        json.dumps({"algorithms": ALGORITHMS, "label_map": LABEL_MAP}, indent=2)
    )

    class_dist = dict(Counter(r["winning_algorithm"] for r in rows))
    tie_pct = round(100.0 * sum(1 for r in rows if r["is_tie"]) / max(1, n), 2)
    manifest = {
        "total_scenarios": n,
        "train_rows": len(splits["train"]),
        "validation_rows": len(splits["validation"]),
        "test_rows": len(splits["test"]),
        "feature_schema": feat_cols,
        "class_distribution": class_dist,
        "tie_percentage": tie_pct,
    }
    (out_dir / "dataset_manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


if __name__ == "__main__":
    print(json.dumps(build_from_manifest(), indent=2))
