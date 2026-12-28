use std::collections::HashMap;

use nexus_scheduler::types::WorkerSnapshot;

#[derive(Debug, Clone)]
pub struct SimulatedMachine {
    pub machine_id: String,
    pub cpu_cores: u32,
    pub mem_normalized: u64,
    pub reserved_cpu: u32,
    pub reserved_mem: u64,
    pub running_tasks: usize,
    pub busy_cpu_seconds: f64,
    pub network_mbps: f64,
    pub latency_ms: f64,
}

impl SimulatedMachine {
    pub fn new(machine_id: String, cpu_cores: u32, mem_normalized: u64) -> Self {
        Self {
            machine_id,
            cpu_cores,
            mem_normalized,
            reserved_cpu: 0,
            reserved_mem: 0,
            running_tasks: 0,
            busy_cpu_seconds: 0.0,
            network_mbps: 1000.0,
            latency_ms: 1.0,
        }
    }

    pub fn free_cpu(&self) -> u32 {
        self.cpu_cores.saturating_sub(self.reserved_cpu)
    }

    pub fn free_mem(&self) -> u64 {
        self.mem_normalized.saturating_sub(self.reserved_mem)
    }
}

#[derive(Debug, Clone)]
pub struct SimulatedCluster {
    machines: HashMap<String, SimulatedMachine>,
    order: Vec<String>,
}

impl SimulatedCluster {
    pub fn new(machines: Vec<SimulatedMachine>) -> Self {
        let mut map = HashMap::new();
        let mut order = Vec::with_capacity(machines.len());
        for m in machines {
            order.push(m.machine_id.clone());
            map.insert(m.machine_id.clone(), m);
        }
        Self {
            machines: map,
            order,
        }
    }

    pub fn reserve(&mut self, machine_id: &str, cpu: u32, mem: u64) -> Result<(), String> {
        let m = self
            .machines
            .get_mut(machine_id)
            .ok_or_else(|| format!("Machine '{}' not found", machine_id))?;
        if m.free_cpu() < cpu || m.free_mem() < mem {
            return Err(format!("Insufficient resources on '{}'", machine_id));
        }
        m.reserved_cpu += cpu;
        m.reserved_mem += mem;
        m.running_tasks += 1;
        Ok(())
    }

    pub fn release(&mut self, machine_id: &str, cpu: u32, mem: u64, duration_s: i64) {
        if let Some(m) = self.machines.get_mut(machine_id) {
            m.reserved_cpu = m.reserved_cpu.saturating_sub(cpu);
            m.reserved_mem = m.reserved_mem.saturating_sub(mem);
            m.running_tasks = m.running_tasks.saturating_sub(1);
            m.busy_cpu_seconds += (cpu as f64) * (duration_s.max(0) as f64);
        }
    }

    pub fn to_worker_snapshots(&self) -> Vec<WorkerSnapshot> {
        self.order
            .iter()
            .filter_map(|id| self.machines.get(id))
            .map(|m| WorkerSnapshot {
                worker_id: m.machine_id.clone(),
                online: true,
                draining: false,
                maintenance: false,
                os_name: "Linux".to_string(),
                architecture: "x86_64".to_string(),
                docker_available: true,
                supported_runtimes: vec!["docker".to_string()],
                cpu_cores: m.cpu_cores,
                reserved_cpu_cores: m.reserved_cpu,
                available_ram_mb: m.mem_normalized,
                reserved_ram_mb: m.reserved_mem,
                cpu_usage_percent: if m.cpu_cores > 0 {
                    (m.reserved_cpu as f32 / m.cpu_cores as f32) * 100.0
                } else {
                    0.0
                },
                has_gpu: false,
                network_mbps: m.network_mbps,
                latency_ms: m.latency_ms,
                queue_wait_ms: (m.running_tasks as f64) * 10.0,
                cached_workloads: Vec::new(),
            })
            .collect()
    }

    pub fn machines(&self) -> Vec<&SimulatedMachine> {
        self.order
            .iter()
            .filter_map(|id| self.machines.get(id))
            .collect()
    }
}
