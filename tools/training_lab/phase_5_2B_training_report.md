# NEXUS Phase 5.2B — GPU-Only Neural Network Training Report

## 1. Hardware & Environment
- **GPU:** `NVIDIA GeForce RTX 4050 Laptop GPU` (`cuda:0`, `5075.0 MB` free VRAM)
- **PyTorch:** `2.6.0+cu124` (`torch.cuda.is_available() == True`)
- **Training Duration:** `0.837s` (early stopping at epoch `24`, `best_val_loss = 0.006128`)
- **Peak VRAM:** `17.34 MB`

## 2. Test-Split Evaluation (`seed=42`, `test.csv = 48` scenarios)

| Model | MAE | MSE | Mean Actual $J$ | Mean Regret | Oracle Match Acc |
|---|---:|---:|---:|---:|---:|
| `always_heft` | 0.270967 | 0.240061 | 0.004478 | 0.004478 | 0.8958 |
| `always_min_min` | 0.270967 | 0.240061 | 0.004478 | 0.004478 | 0.8958 |
| `ridge_baseline` | 0.073898 | 0.015917 | 0.004478 | 0.004478 | 0.8958 |
| **`nn_rtx4050`** | **0.056534** | 0.017598 | 0.004478 | 0.004478 | 0.8958 |

## 3. Reproducibility Command
```cmd
cd /d D:\nexus
python tools\training_lab\train_meta_scheduler.py --device cuda --epochs 100 --seed 42
```
