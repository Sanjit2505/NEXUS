"""Unit tests for NEXUS Phase 5.1A streaming dataset preprocessing."""

from pathlib import Path
import pyarrow.parquet as pq

from tools.dataset_pipeline.dag_parser import detect_cycles, parse_dag_task_name
from tools.dataset_pipeline.pipeline import (
    process_batch_instances,
    process_batch_tasks,
    process_machine_meta,
)
from tools.dataset_pipeline.validators import validate_duration


def test_dag_parsing_and_cycles():
    assert parse_dag_task_name("M1") == ([], True, "root")
    assert parse_dag_task_name("R2_1") == (["1"], False, "parsed")
    assert parse_dag_task_name("J4_2_3") == (["2", "3"], False, "parsed")
    assert parse_dag_task_name("task_LTg0==") == ([], True, "opaque_name")

    cyclic = detect_cycles({"1": ["2"], "2": ["1"], "3": []})
    assert cyclic == {"1", "2"}


def test_duration_validation():
    assert validate_duration(100, 150) == (50, True, "ok")
    assert validate_duration(150, 100) == (None, False, "negative_duration")
    assert validate_duration(None, 100) == (None, False, "missing_timestamp")


def test_headerless_and_header_parquet_roundtrip(tmp_path: Path):
    raw_m = tmp_path / "machine_meta.csv"
    raw_m.write_text("m_1,0,219,17,96,100,USING\nm_bad,0,1,1,0,100,USING\n", encoding="utf-8")
    out_m = tmp_path / "machines.parquet"
    q_m = tmp_path / "machines_q.parquet"
    st_m = process_machine_meta(raw_m, out_m, q_m, chunk_size=1)
    assert st_m.valid_rows == 1
    assert st_m.quarantined_rows == 1
    assert pq.read_table(out_m).num_rows == 1

    raw_t = tmp_path / "batch_task.csv"
    raw_t.write_text("M1,1,j_1,1,Terminated,10,20,100,0.2\nR2_1,1,j_1,1,Terminated,30,20,100,0.2\n", encoding="utf-8")
    out_t = tmp_path / "tasks.parquet"
    q_t = tmp_path / "tasks_q.parquet"
    st_t = process_batch_tasks(raw_t, out_t, q_t, chunk_size=1)
    assert st_t.valid_rows == 1
    assert st_t.quarantined_rows == 1

    raw_i = tmp_path / "batch_instance.csv"
    raw_i.write_text(
        "instance_name,task_name,job_name,task_type,status,start_time,end_time,machine_id,seq_no,total_seq_no,cpu_avg,cpu_max,mem_avg,mem_max\n"
        "ins_1,M1,j_1,1,Terminated,10,25,m_1,1,1,10.0,20.0,0.1,0.2\n",
        encoding="utf-8",
    )
    out_i = tmp_path / "instances.parquet"
    q_i = tmp_path / "instances_q.parquet"
    st_i = process_batch_instances(raw_i, out_i, q_i, chunk_size=1)
    assert st_i.valid_rows == 1
    assert st_i.quarantined_rows == 0
