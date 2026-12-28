# NEXUS Phase 5.2C.2 — Decision Signal & Scenario Diversity Audit

## 1. Dataset-Wide Tie Analysis (320 Scenarios)
| Split | Total | Tied Scenarios | Tied % | Unique-Winner Scenarios | Unique % |
|---|---:|---:|---:|---:|---:|
| `train.csv` | 224 | 189 | 84.38% | 35 | 15.62% |
| `validation.csv` | 48 | 39 | 81.25% | 9 | 18.75% |
| `test.csv` | 48 | 43 | 89.58% | 5 | 10.42% |
| **Total** | **320** | **271** | **84.69%** | **49** | **15.31%** |

## 2. Why Decision Signal Is Weak
1. **Low-contention trace windows:** Most 20–100 task windows on 10–20 machines (`96` cores each in `machines.parquet`) have `workload_to_capacity_ratio << 1.0`, so queueing rarely occurs and all 5 algorithms tie at `J = 0.0`.
2. **Insufficient unique-winner representation:** Only `35` training rows (`15.62%`) and `5` test rows (`10.42%`) have a unique winner, giving the MLP very little non-tied gradient signal.

## 3. Evidence-Based Recommendations
1. **Increase contention density:** Use smaller machine counts (`2..8` workers) and larger task bursts (`200..500` tasks, `arrival_scale = 0.0` or `0.001`) so `workload_to_capacity_ratio > 1.0` occurs regularly.
2. **Include more DAG-heavy job windows** so `HeftScheduler`'s upward-rank ordering diverges from `MinMin`/`MaxMin`/`FCFS`.

## 4. Final Decision
The current 320-scenario dataset is **not yet diverse enough** (`84.69%` ties) for a meta-scheduler to learn strong algorithm-selection boundaries. Increasing burst contention and DAG-rich scenarios is recommended before retraining.
