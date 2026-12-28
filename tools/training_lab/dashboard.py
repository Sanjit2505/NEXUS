"""NEXUS Phase 5.2A Visual Neural-Network Training Lab (Streamlit + Plotly)."""

import json
import subprocess
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

ARTIFACTS = Path(r"D:\nexus\tools\training_lab\artifacts")
ALGORITHMS = ["FCFS", "Round Robin", "Min-Min", "Max-Min", "HEFT"]

st.set_page_config(page_title="NEXUS Training Lab", layout="wide")
st.title("NEXUS — Neural Network Training Lab (Phase 5.2A)")

# E. Training Controls
ctrl_path = ARTIFACTS / "control.json"
status = "idle"
if ctrl_path.exists():
    status = json.loads(ctrl_path.read_text()).get("state", "idle")

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Trainer Status", status.upper())
if c2.button("Start Training (20 Epochs)"):
    subprocess.Popen([sys.executable, "-m", "tools.training_lab.trainer", "--epochs", "20"])
if c3.button("Pause"):
    ctrl_path.write_text(json.dumps({"state": "paused"}))
if c4.button("Resume"):
    ctrl_path.write_text(json.dumps({"state": "running"}))
if c5.button("Stop"):
    ctrl_path.write_text(json.dumps({"state": "stopped"}))

# A. Network Architecture View
st.subheader("A. StrategySelectionNet Architecture (8 → 64 → 32 → 5)")
arch_fig = go.Figure()
layers = [("Input (8)", 0, 8), ("Hidden 1 (64, ReLU)", 1, 10), ("Hidden 2 (32, ReLU)", 2, 7), ("Output (5 Schedulers)", 3, 5)]
for name, x, count in layers:
    ys = [i - count / 2.0 for i in range(count)]
    arch_fig.add_trace(go.Scatter(x=[x] * count, y=ys, mode="markers", marker=dict(size=14), name=name))
arch_fig.update_layout(template="plotly_dark", height=260, xaxis_title="Layer", yaxis_visible=False)
st.plotly_chart(arch_fig, width="stretch")

metrics_path = ARTIFACTS / "metrics.jsonl"
if metrics_path.exists() and metrics_path.read_text().strip():
    rows = [json.loads(line) for line in metrics_path.read_text().splitlines() if line.strip()]
    df = pd.DataFrame(rows)
    latest = rows[-1]

    # B. Live Learning Graphs & C. GPU Monitoring
    col1, col2 = st.columns(2)
    with col1:
        st.subheader("B. Live Loss & Accuracy")
        loss_fig = px.line(df, x="epoch", y=["train_loss", "val_loss", "val_acc"], template="plotly_dark")
        st.plotly_chart(loss_fig, width="stretch")
    with col2:
        st.subheader("C. GPU, VRAM, CPU & RAM")
        g1, g2, g3, g4 = st.columns(4)
        g1.metric("GPU Util %", f"{latest['gpu_util_pct']}%")
        g2.metric("VRAM (MB)", f"{latest['vram_used_mb']}")
        g3.metric("CPU %", f"{latest['cpu_pct']}%")
        g4.metric("RAM %", f"{latest['ram_pct']}%")
        sys_fig = px.line(df, x="epoch", y=["gpu_util_pct", "cpu_pct", "ram_pct"], template="plotly_dark")
        st.plotly_chart(sys_fig, width="stretch")

    # D. Scheduler Learning
    st.subheader("D. Scheduler Confusion Matrix & Per-Class Metrics")
    cm_fig = px.imshow(latest["confusion_matrix"], x=ALGORITHMS, y=ALGORITHMS, text_auto=True, template="plotly_dark")
    st.plotly_chart(cm_fig, width="stretch")
else:
    st.info("No training metrics yet. Click 'Start Training' above to begin.")
