"""Streaming CSV-to-Parquet preprocessing pipeline for Alibaba Cluster Trace 2018."""

import argparse
import csv
import hashlib
import json
import os
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any, Dict, List, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from tools.dataset_pipeline.dag_parser import parse_dag_task_name
from tools.dataset_pipeline.validators import parse_float, parse_int, validate_duration

PIPELINE_VERSION = "5.1A-1.0.0"


@dataclass
class TableStats:
    source_file: str
    source_size_bytes: int
    output_file: str
    output_size_bytes: int
    input_rows: int
    valid_rows: int
    quarantined_rows: int
    duration_s: float
    extra: Dict[str, Any]


def sha256_file_sample(path: Path) -> str:
    """Computes SHA-256 of a file using streaming 1MB reads."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _atomic_finalize(tmp_path: Path, final_path: Path) -> None:
    if final_path.exists():
        final_path.unlink()
    tmp_path.replace(final_path)


def process_machine_meta(
    raw_path: Path,
    out_path: Path,
    quarantine_path: Path,
    chunk_size: int = 100_000,
    row_group_size: int = 100_000,
) -> TableStats:
    t0 = time.time()
    schema = pa.schema([
        ("machine_id", pa.string()),
        ("time_stamp", pa.int64()),
        ("failure_domain_1", pa.int64()),
        ("failure_domain_2", pa.int64()),
        ("cpu_num", pa.int64()),
        ("mem_size", pa.float64()),
        ("status", pa.string()),
    ])
    q_schema = pa.schema([
        ("raw_line", pa.string()),
        ("rejection_reason", pa.string()),
    ])

    tmp_out = Path(f"{out_path}.tmp")
    tmp_q = Path(f"{quarantine_path}.tmp")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)

    writer = pq.ParquetWriter(tmp_out, schema, compression="snappy")
    q_writer = pq.ParquetWriter(tmp_q, q_schema, compression="snappy")

    input_rows = valid_rows = quarantined_rows = 0
    batch: List[Dict[str, Any]] = []
    q_batch: List[Dict[str, Any]] = []

    with open(raw_path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        for row in reader:
            input_rows += 1
            if len(row) != 7:
                quarantined_rows += 1
                q_batch.append({"raw_line": ",".join(row), "rejection_reason": "wrong_column_count"})
            else:
                ts = parse_int(row[1])
                fd1 = parse_int(row[2])
                fd2 = parse_int(row[3])
                cpu = parse_int(row[4])
                mem = parse_float(row[5])
                if not row[0].strip() or ts is None or cpu is None or cpu <= 0 or mem is None or mem <= 0:
                    quarantined_rows += 1
                    q_batch.append({"raw_line": ",".join(row), "rejection_reason": "invalid_machine_resource_or_ts"})
                else:
                    valid_rows += 1
                    batch.append({
                        "machine_id": row[0].strip(),
                        "time_stamp": ts,
                        "failure_domain_1": fd1,
                        "failure_domain_2": fd2,
                        "cpu_num": cpu,
                        "mem_size": mem,
                        "status": row[6].strip(),
                    })

            if len(batch) >= chunk_size:
                writer.write_table(pa.Table.from_pylist(batch, schema=schema), row_group_size=row_group_size)
                batch.clear()
            if len(q_batch) >= chunk_size:
                q_writer.write_table(pa.Table.from_pylist(q_batch, schema=q_schema), row_group_size=row_group_size)
                q_batch.clear()

    if batch:
        writer.write_table(pa.Table.from_pylist(batch, schema=schema), row_group_size=row_group_size)
    if q_batch:
        q_writer.write_table(pa.Table.from_pylist(q_batch, schema=q_schema), row_group_size=row_group_size)

    writer.close()
    q_writer.close()
    _atomic_finalize(tmp_out, out_path)
    _atomic_finalize(tmp_q, quarantine_path)

    return TableStats(
        source_file=raw_path.name,
        source_size_bytes=raw_path.stat().st_size,
        output_file=str(out_path),
        output_size_bytes=out_path.stat().st_size,
        input_rows=input_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        duration_s=round(time.time() - t0, 2),
        extra={},
    )


def process_batch_tasks(
    raw_path: Path,
    out_path: Path,
    quarantine_path: Path,
    chunk_size: int = 200_000,
    row_group_size: int = 200_000,
) -> TableStats:
    t0 = time.time()
    schema = pa.schema([
        ("task_name", pa.string()),
        ("instance_num", pa.int64()),
        ("job_name", pa.string()),
        ("task_type", pa.int64()),
        ("status", pa.string()),
        ("start_time", pa.int64()),
        ("end_time", pa.int64()),
        ("plan_cpu", pa.float64()),
        ("plan_mem", pa.float64()),
        ("task_duration_s", pa.int64()),
        ("parent_task_ids", pa.list_(pa.string())),
        ("dependency_count", pa.int64()),
        ("is_independent_task", pa.bool_()),
        ("dependency_parse_status", pa.string()),
    ])
    q_schema = pa.schema([
        ("raw_line", pa.string()),
        ("rejection_reason", pa.string()),
    ])

    tmp_out = Path(f"{out_path}.tmp")
    tmp_q = Path(f"{quarantine_path}.tmp")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)

    writer = pq.ParquetWriter(tmp_out, schema, compression="snappy")
    q_writer = pq.ParquetWriter(tmp_q, q_schema, compression="snappy")

    input_rows = valid_rows = quarantined_rows = 0
    dag_parsed = dag_root = dag_opaque = 0
    batch: List[Dict[str, Any]] = []
    q_batch: List[Dict[str, Any]] = []

    with open(raw_path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        for row in reader:
            input_rows += 1
            if len(row) != 9:
                quarantined_rows += 1
                q_batch.append({"raw_line": ",".join(row), "rejection_reason": "wrong_column_count"})
            else:
                st = parse_int(row[5])
                et = parse_int(row[6])
                dur, dur_ok, dur_reason = validate_duration(st, et)
                if not row[0].strip() or not row[2].strip() or not dur_ok:
                    quarantined_rows += 1
                    q_batch.append({"raw_line": ",".join(row), "rejection_reason": dur_reason})
                else:
                    parents, is_indep, parse_status = parse_dag_task_name(row[0])
                    if parse_status == "parsed":
                        dag_parsed += 1
                    elif parse_status == "root":
                        dag_root += 1
                    else:
                        dag_opaque += 1

                    valid_rows += 1
                    batch.append({
                        "task_name": row[0].strip(),
                        "instance_num": parse_int(row[1]),
                        "job_name": row[2].strip(),
                        "task_type": parse_int(row[3]),
                        "status": row[4].strip(),
                        "start_time": st,
                        "end_time": et,
                        "plan_cpu": parse_float(row[7]),
                        "plan_mem": parse_float(row[8]),
                        "task_duration_s": dur,
                        "parent_task_ids": parents,
                        "dependency_count": len(parents),
                        "is_independent_task": is_indep,
                        "dependency_parse_status": parse_status,
                    })

            if len(batch) >= chunk_size:
                writer.write_table(pa.Table.from_pylist(batch, schema=schema), row_group_size=row_group_size)
                batch.clear()
            if len(q_batch) >= chunk_size:
                q_writer.write_table(pa.Table.from_pylist(q_batch, schema=q_schema), row_group_size=row_group_size)
                q_batch.clear()

    if batch:
        writer.write_table(pa.Table.from_pylist(batch, schema=schema), row_group_size=row_group_size)
    if q_batch:
        q_writer.write_table(pa.Table.from_pylist(q_batch, schema=q_schema), row_group_size=row_group_size)

    writer.close()
    q_writer.close()
    _atomic_finalize(tmp_out, out_path)
    _atomic_finalize(tmp_q, quarantine_path)

    return TableStats(
        source_file=raw_path.name,
        source_size_bytes=raw_path.stat().st_size,
        output_file=str(out_path),
        output_size_bytes=out_path.stat().st_size,
        input_rows=input_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        duration_s=round(time.time() - t0, 2),
        extra={"dag_parsed": dag_parsed, "dag_root": dag_root, "dag_opaque": dag_opaque},
    )


def process_batch_instances(
    raw_path: Path,
    out_path: Path,
    quarantine_path: Path,
    chunk_size: int = 200_000,
    row_group_size: int = 200_000,
) -> TableStats:
    t0 = time.time()
    schema = pa.schema([
        ("instance_name", pa.string()),
        ("task_name", pa.string()),
        ("job_name", pa.string()),
        ("task_type", pa.int64()),
        ("status", pa.string()),
        ("start_time", pa.int64()),
        ("end_time", pa.int64()),
        ("machine_id", pa.string()),
        ("seq_no", pa.int64()),
        ("total_seq_no", pa.int64()),
        ("cpu_avg", pa.float64()),
        ("cpu_max", pa.float64()),
        ("mem_avg", pa.float64()),
        ("mem_max", pa.float64()),
        ("execution_duration_s", pa.int64()),
        ("valid_execution_record", pa.bool_()),
        ("retry_number", pa.int64()),
    ])
    q_schema = pa.schema([
        ("raw_line", pa.string()),
        ("rejection_reason", pa.string()),
    ])

    tmp_out = Path(f"{out_path}.tmp")
    tmp_q = Path(f"{quarantine_path}.tmp")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)

    writer = pq.ParquetWriter(tmp_out, schema, compression="snappy")
    q_writer = pq.ParquetWriter(tmp_q, q_schema, compression="snappy")

    input_rows = valid_rows = quarantined_rows = 0
    batch: List[Dict[str, Any]] = []
    q_batch: List[Dict[str, Any]] = []

    with open(raw_path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        header = next(reader, None)  # skip header row
        for row in reader:
            input_rows += 1
            if len(row) != 14:
                quarantined_rows += 1
                q_batch.append({"raw_line": ",".join(row), "rejection_reason": "wrong_column_count"})
            else:
                st = parse_int(row[5])
                et = parse_int(row[6])
                dur, dur_ok, dur_reason = validate_duration(st, et)
                if not row[0].strip() or not dur_ok:
                    quarantined_rows += 1
                    q_batch.append({"raw_line": ",".join(row), "rejection_reason": dur_reason})
                else:
                    seq = parse_int(row[8]) or 1
                    valid_rows += 1
                    batch.append({
                        "instance_name": row[0].strip(),
                        "task_name": row[1].strip(),
                        "job_name": row[2].strip(),
                        "task_type": parse_int(row[3]),
                        "status": row[4].strip(),
                        "start_time": st,
                        "end_time": et,
                        "machine_id": row[7].strip(),
                        "seq_no": seq,
                        "total_seq_no": parse_int(row[9]),
                        "cpu_avg": parse_float(row[10]),
                        "cpu_max": parse_float(row[11]),
                        "mem_avg": parse_float(row[12]),
                        "mem_max": parse_float(row[13]),
                        "execution_duration_s": dur,
                        "valid_execution_record": True,
                        "retry_number": max(0, seq - 1),
                    })

            if len(batch) >= chunk_size:
                writer.write_table(pa.Table.from_pylist(batch, schema=schema), row_group_size=row_group_size)
                batch.clear()
            if len(q_batch) >= chunk_size:
                q_writer.write_table(pa.Table.from_pylist(q_batch, schema=q_schema), row_group_size=row_group_size)
                q_batch.clear()

    if batch:
        writer.write_table(pa.Table.from_pylist(batch, schema=schema), row_group_size=row_group_size)
    if q_batch:
        q_writer.write_table(pa.Table.from_pylist(q_batch, schema=q_schema), row_group_size=row_group_size)

    writer.close()
    q_writer.close()
    _atomic_finalize(tmp_out, out_path)
    _atomic_finalize(tmp_q, quarantine_path)

    return TableStats(
        source_file=raw_path.name,
        source_size_bytes=raw_path.stat().st_size,
        output_file=str(out_path),
        output_size_bytes=out_path.stat().st_size,
        input_rows=input_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        duration_s=round(time.time() - t0, 2),
        extra={},
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="NEXUS Phase 5.1A Alibaba 2018 Streaming Preprocessor")
    parser.add_argument("--raw-dir", default=r"D:\nexus\datasets\external\alibaba 2018\raw")
    parser.add_argument("--out-dir", default=r"D:\nexus\datasets\external\alibaba_2018\processed")
    parser.add_argument("--meta-dir", default=r"D:\nexus\datasets\external\alibaba_2018\metadata")
    parser.add_argument("--chunk-size", type=int, default=200_000)
    parser.add_argument("--skip-usage", action="store_true", help="Skip 3.5GB machine_usage_bigger.csv")
    args = parser.parse_args()

    raw_dir = Path(args.raw_dir)
    out_dir = Path(args.out_dir)
    meta_dir = Path(args.meta_dir)
    q_dir = out_dir / "quarantine"

    stats: List[TableStats] = []
    if (raw_dir / "machine_meta.csv").exists():
        print("Processing machine_meta.csv...")
        stats.append(process_machine_meta(raw_dir / "machine_meta.csv", out_dir / "machines.parquet", q_dir / "machines_quarantine.parquet", args.chunk_size))
    if (raw_dir / "batch_task.csv").exists():
        print("Processing batch_task.csv...")
        stats.append(process_batch_tasks(raw_dir / "batch_task.csv", out_dir / "tasks.parquet", q_dir / "tasks_quarantine.parquet", args.chunk_size))
    if (raw_dir / "batch_instance.csv").exists():
        print("Processing batch_instance.csv...")
        stats.append(process_batch_instances(raw_dir / "batch_instance.csv", out_dir / "instances.parquet", q_dir / "instances_quarantine.parquet", args.chunk_size))

    meta_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"pipeline_version": PIPELINE_VERSION, "tables": [asdict(s) for s in stats]}
    (meta_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    lines = ["# Alibaba 2018 Preprocessing Report (Phase 5.1A)\n", f"Pipeline Version: `{PIPELINE_VERSION}`\n"]
    for s in stats:
        lines.append(
            f"- **{s.source_file}** ({s.source_size_bytes/1048576:.2f} MB) -> `{Path(s.output_file).name}` ({s.output_size_bytes/1048576:.2f} MB): "
            f"input={s.input_rows:,}, valid={s.valid_rows:,}, quarantined={s.quarantined_rows:,}, time={s.duration_s}s, extra={s.extra}"
        )
    (meta_dir / "preprocessing_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("Done! Report written to", meta_dir / "preprocessing_report.md")


if __name__ == "__main__":
    main()
