"""Phase 5.2C.17: Export MetaSchedulerMLP (seed 2026) to ONNX and verify numerical parity."""

import hashlib
import json
import shutil
import sys
from pathlib import Path

import numpy as np
import onnx
import onnxruntime as ort
import torch

sys.path.insert(0, r"D:\nexus")
from tools.training_lab.train_meta_scheduler import ALGORITHMS, MetaSchedulerMLP, load_split


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> None:
    ckpt_path = Path(r"D:\nexus\tools\training_lab\results_v4\nn_v4_seed_2026.pt")
    art_dir = Path(r"D:\nexus\tools\training_lab\artifacts_v4")
    deploy_dir = Path(r"D:\nexus\tools\training_lab\deployment_v4")
    deploy_dir.mkdir(parents=True, exist_ok=True)

    scaler = json.loads((art_dir / "scaler.json").read_text(encoding="utf-8"))
    feat_cols = scaler["features"]
    mean = np.array(scaler["mean"], dtype=np.float32)
    std = np.array(scaler["std"], dtype=np.float32)

    model = MetaSchedulerMLP(input_dim=len(feat_cols), hidden_dims=(64, 32), output_dim=5)
    model.load_state_dict(torch.load(ckpt_path, map_location="cpu", weights_only=True))
    model.eval()

    onnx_path = deploy_dir / "meta_scheduler_v4.onnx"
    dummy_input = torch.randn(1, len(feat_cols), dtype=torch.float32)
    torch.onnx.export(
        model,
        dummy_input,
        str(onnx_path),
        export_params=True,
        opset_version=17,
        do_constant_folding=True,
        input_names=["features"],
        output_names=["scores"],
        dynamic_axes={"features": {0: "batch_size"}, "scores": {0: "batch_size"}},
    )

    onnx_model = onnx.load(str(onnx_path))
    onnx.checker.check_model(onnx_model)

    shutil.copy(art_dir / "scaler.json", deploy_dir / "scaler.json")
    shutil.copy(art_dir / "label_map.json", deploy_dir / "label_map.json")

    # Numerical parity on validation.csv (384 rows, never touching test_v4)
    x_val, _ = load_split(art_dir / "validation.csv", feat_cols, mean, std)
    with torch.no_grad():
        pt_out = model(torch.tensor(x_val)).numpy()

    sess = ort.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    ort_out = sess.run(["scores"], {"features": x_val})[0]

    assert pt_out.shape == ort_out.shape
    assert not np.isnan(ort_out).any() and not np.isinf(ort_out).any()

    abs_diff = np.abs(pt_out - ort_out)
    max_diff = float(np.max(abs_diff))
    mean_diff = float(np.mean(abs_diff))
    argmin_agree = float(np.mean(np.argmin(pt_out, axis=1) == np.argmin(ort_out, axis=1)))

    meta = {
        "checkpoint_path": str(ckpt_path),
        "checkpoint_sha256": sha256_file(ckpt_path),
        "onnx_path": str(onnx_path),
        "onnx_size_bytes": onnx_path.stat().st_size,
        "opset_version": 17,
        "input_features": feat_cols,
        "output_algorithms": ALGORITHMS,
        "validation_rows_checked": len(x_val),
        "max_abs_diff": max_diff,
        "mean_abs_diff": mean_diff,
        "argmin_agreement": argmin_agree,
    }
    (deploy_dir / "deployment_manifest.json").write_text(json.dumps(meta, indent=2))
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
