use sysinfo::System;

#[derive(Debug, Clone)]
pub struct SystemSnapshot {
    pub hostname: String,
    pub os_name: String,
    pub os_version: String,
    pub cpu_brand: String,
    pub cpu_cores: u32,
    pub total_memory_mb: u64,
    pub available_memory_mb: u64,
    pub cpu_usage_percent: f32,
}

pub fn collect_system_snapshot(sys: &mut System) -> SystemSnapshot {
    sys.refresh_memory();
    sys.refresh_cpu_all();

    let hostname = System::host_name().unwrap_or_else(|| "unknown-host".to_string());
    let os_name = System::name().unwrap_or_else(|| std::env::consts::OS.to_string());
    let os_version = System::os_version().unwrap_or_else(|| "unknown".to_string());

    let cpus = sys.cpus();
    let cpu_brand = cpus
        .first()
        .map(|c| c.brand().trim().to_string())
        .filter(|b| !b.is_empty())
        .unwrap_or_else(|| "Unknown CPU".to_string());

    let cpu_cores = sys
        .physical_core_count()
        .unwrap_or_else(|| cpus.len())
        .max(1) as u32;
    let total_memory_mb = (sys.total_memory() / (1024 * 1024)).max(1);
    let available_memory_mb = sys.available_memory() / (1024 * 1024);
    let cpu_usage_percent = sys.global_cpu_usage();

    SystemSnapshot {
        hostname,
        os_name,
        os_version,
        cpu_brand,
        cpu_cores,
        total_memory_mb,
        available_memory_mb,
        cpu_usage_percent,
    }
}
