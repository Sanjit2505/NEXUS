use std::fs::File;
use std::path::Path;

use arrow::array::{Array, Float64Array, Int64Array, ListArray, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::cluster::SimulatedMachine;

#[derive(Debug, Clone)]
pub struct SimTask {
    pub task_id: String,
    pub job_name: String,
    pub task_name: String,
    pub arrival_time_s: i64,
    pub duration_s: i64,
    pub cpu_cores_required: u32,
    pub mem_normalized_required: u64,
    pub parent_task_ids: Vec<String>,
    pub is_independent: bool,
}

pub fn load_machines_bounded(path: &Path, limit: usize) -> Result<Vec<SimulatedMachine>, String> {
    let file =
        File::open(path).map_err(|e| format!("Failed to open '{}': {}", path.display(), e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| e.to_string())?
        .with_batch_size(limit.min(8192))
        .with_limit(limit);
    let reader = builder.build().map_err(|e| e.to_string())?;

    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| e.to_string())?;
        let ids = batch
            .column_by_name("machine_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let cpus = batch
            .column_by_name("cpu_num")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mems = batch
            .column_by_name("mem_size")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        for i in 0..batch.num_rows() {
            out.push(SimulatedMachine::new(
                ids.value(i).to_string(),
                (cpus.value(i).max(1)) as u32,
                (mems.value(i).max(1.0).round()) as u64,
            ));
        }
    }
    Ok(out)
}

pub fn load_tasks_bounded(path: &Path, limit: usize) -> Result<Vec<SimTask>, String> {
    let file =
        File::open(path).map_err(|e| format!("Failed to open '{}': {}", path.display(), e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| e.to_string())?
        .with_batch_size(limit.min(8192))
        .with_limit(limit);
    let reader = builder.build().map_err(|e| e.to_string())?;

    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| e.to_string())?;
        let task_names = batch
            .column_by_name("task_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let job_names = batch
            .column_by_name("job_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let starts = batch
            .column_by_name("start_time")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let durs = batch
            .column_by_name("task_duration_s")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let cpus = batch
            .column_by_name("plan_cpu")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let mems = batch
            .column_by_name("plan_mem")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let parents_col = batch
            .column_by_name("parent_task_ids")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        for i in 0..batch.num_rows() {
            let cpu_req = if cpus.is_null(i) {
                1
            } else {
                ((cpus.value(i) / 100.0).ceil().max(1.0)) as u32
            };
            let mem_req = if mems.is_null(i) {
                1
            } else {
                (mems.value(i).ceil().max(1.0)) as u64
            };
            let mut parents = Vec::new();
            if !parents_col.is_null(i) {
                let arr = parents_col.value(i);
                if let Some(str_arr) = arr.as_any().downcast_ref::<StringArray>() {
                    for j in 0..str_arr.len() {
                        parents.push(str_arr.value(j).to_string());
                    }
                }
            }
            let is_indep = parents.is_empty();
            out.push(SimTask {
                task_id: format!("{}:{}", job_names.value(i), task_names.value(i)),
                job_name: job_names.value(i).to_string(),
                task_name: task_names.value(i).to_string(),
                arrival_time_s: starts.value(i),
                duration_s: durs.value(i).max(1),
                cpu_cores_required: cpu_req,
                mem_normalized_required: mem_req,
                parent_task_ids: parents,
                is_independent: is_indep,
            });
        }
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct SimInstanceRecord {
    pub job_name: String,
    pub task_name: String,
    pub end_time_s: i64,
    pub execution_duration_s: i64,
}

pub fn load_instances_bounded(path: &Path, limit: usize) -> Result<Vec<SimInstanceRecord>, String> {
    let file =
        File::open(path).map_err(|e| format!("Failed to open '{}': {}", path.display(), e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| e.to_string())?
        .with_batch_size(limit.min(8192))
        .with_limit(limit);
    let reader = builder.build().map_err(|e| e.to_string())?;

    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| e.to_string())?;
        let task_names = batch
            .column_by_name("task_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let job_names = batch
            .column_by_name("job_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ends = batch
            .column_by_name("end_time")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let durs = batch
            .column_by_name("execution_duration_s")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        for i in 0..batch.num_rows() {
            out.push(SimInstanceRecord {
                job_name: job_names.value(i).to_string(),
                task_name: task_names.value(i).to_string(),
                end_time_s: ends.value(i),
                execution_duration_s: durs.value(i).max(0),
            });
        }
    }
    Ok(out)
}

/// Causally estimates execution duration using ONLY instance records
/// that completed at or before `task.arrival_time_s` (no future leakage).
pub fn apply_instance_durations(tasks: &mut [SimTask], instances: &[SimInstanceRecord]) -> usize {
    let mut matched = 0;
    for t in tasks.iter_mut() {
        let mut sum: i64 = 0;
        let mut cnt: usize = 0;
        for inst in instances {
            if inst.execution_duration_s > 0
                && inst.end_time_s <= t.arrival_time_s
                && inst.job_name == t.job_name
                && inst.task_name == t.task_name
            {
                sum += inst.execution_duration_s;
                cnt += 1;
            }
        }
        if cnt > 0 {
            t.duration_s = (sum / (cnt as i64)).max(1);
            matched += 1;
        }
    }
    matched
}

pub fn load_tasks_window(path: &Path, offset: usize, limit: usize) -> Result<Vec<SimTask>, String> {
    let file =
        File::open(path).map_err(|e| format!("Failed to open '{}': {}", path.display(), e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| e.to_string())?
        .with_batch_size(limit.min(8192))
        .with_offset(offset)
        .with_limit(limit);
    let reader = builder.build().map_err(|e| e.to_string())?;

    let mut out = Vec::new();
    for batch_res in reader {
        let batch = batch_res.map_err(|e| e.to_string())?;
        let task_names = batch
            .column_by_name("task_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let job_names = batch
            .column_by_name("job_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let starts = batch
            .column_by_name("start_time")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let durs = batch
            .column_by_name("task_duration_s")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let cpus = batch
            .column_by_name("plan_cpu")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let mems = batch
            .column_by_name("plan_mem")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let parents_col = batch
            .column_by_name("parent_task_ids")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        for i in 0..batch.num_rows() {
            let cpu_req = if cpus.is_null(i) {
                1
            } else {
                ((cpus.value(i) / 100.0).ceil().max(1.0)) as u32
            };
            let mem_req = if mems.is_null(i) {
                1
            } else {
                (mems.value(i).ceil().max(1.0)) as u64
            };
            let mut parents = Vec::new();
            if !parents_col.is_null(i) {
                let arr = parents_col.value(i);
                if let Some(str_arr) = arr.as_any().downcast_ref::<StringArray>() {
                    for j in 0..str_arr.len() {
                        parents.push(str_arr.value(j).to_string());
                    }
                }
            }
            let is_indep = parents.is_empty();
            out.push(SimTask {
                task_id: format!("{}:{}", job_names.value(i), task_names.value(i)),
                job_name: job_names.value(i).to_string(),
                task_name: task_names.value(i).to_string(),
                arrival_time_s: starts.value(i),
                duration_s: durs.value(i).max(1),
                cpu_cores_required: cpu_req,
                mem_normalized_required: mem_req,
                parent_task_ids: parents,
                is_independent: is_indep,
            });
        }
    }
    Ok(out)
}
