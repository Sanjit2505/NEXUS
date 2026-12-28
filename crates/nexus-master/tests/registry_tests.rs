use std::time::Duration;

use nexus_master::registry::{ConnectionStatus, WorkerRegistry};
use nexus_proto::v1::{Heartbeat, WorkerRegistration, WorkerStatus};

fn sample_registration(worker_id: &str) -> WorkerRegistration {
    WorkerRegistration {
        worker_id: worker_id.to_string(),
        hostname: "win10-laptop".to_string(),
        os_name: "Windows".to_string(),
        os_version: "10.0.19045".to_string(),
        cpu_brand: "Intel Core i5".to_string(),
        cpu_cores: 8,
        total_memory_mb: 16384,
        available_memory_mb: 10240,
        ..Default::default()
    }
}

#[tokio::test]
async fn test_worker_registration_and_duplicate_rejection() {
    let registry = WorkerRegistry::new(3);

    // First registration succeeds
    let res = registry.register(sample_registration("worker-1")).await;
    assert!(res.is_ok(), "Expected registration to succeed: {:?}", res);

    let workers = registry.list_workers().await;
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].worker_id, "worker-1");
    assert_eq!(workers[0].status, ConnectionStatus::Online);

    // Duplicate registration while ONLINE is rejected
    let dup = registry.register(sample_registration("worker-1")).await;
    assert!(
        dup.is_err(),
        "Expected duplicate registration to be rejected"
    );

    // Second distinct worker succeeds
    let res2 = registry.register(sample_registration("worker-2")).await;
    assert!(res2.is_ok());
    assert_eq!(registry.list_workers().await.len(), 2);
}

#[tokio::test]
async fn test_invalid_registration_rejected() {
    let registry = WorkerRegistry::new(3);

    let mut bad = sample_registration("");
    assert!(registry.register(bad.clone()).await.is_err());

    bad.worker_id = "worker-bad".to_string();
    bad.cpu_cores = 0;
    assert!(registry.register(bad).await.is_err());
}

#[tokio::test]
async fn test_heartbeat_timeout_marks_worker_offline_and_allows_reregister() {
    let registry = WorkerRegistry::new(3);
    registry
        .register(sample_registration("worker-timeout"))
        .await
        .unwrap();

    // Immediately checking with a 1s timeout should not mark it offline
    let timed_out = registry.check_timeouts(Duration::from_secs(1)).await;
    assert!(timed_out.is_empty());

    // Wait 120ms and check with a 50ms timeout -> should mark OFFLINE
    tokio::time::sleep(Duration::from_millis(120)).await;
    let timed_out = registry.check_timeouts(Duration::from_millis(50)).await;
    assert_eq!(timed_out, vec!["worker-timeout".to_string()]);

    let workers = registry.list_workers().await;
    assert_eq!(workers[0].status, ConnectionStatus::Offline);

    // Now that it's OFFLINE, re-registration should succeed
    let rereg = registry
        .register(sample_registration("worker-timeout"))
        .await;
    assert!(rereg.is_ok());
    assert_eq!(
        registry.list_workers().await[0].status,
        ConnectionStatus::Online
    );
}

#[tokio::test]
async fn test_heartbeat_updates_metrics_and_rejects_unregistered() {
    let registry = WorkerRegistry::new(3);

    // Heartbeat from unregistered worker fails
    let hb_unreg = Heartbeat {
        worker_id: "unknown".to_string(),
        status: WorkerStatus::Online as i32,
        available_memory_mb: 4096,
        cpu_usage_percent: 12.5,
        timestamp_unix_ms: 1700000000000,
        ..Default::default()
    };
    assert!(registry.record_heartbeat(hb_unreg).await.is_err());

    // Register and send valid heartbeat
    registry
        .register(sample_registration("worker-hb"))
        .await
        .unwrap();
    let hb = Heartbeat {
        worker_id: "worker-hb".to_string(),
        status: WorkerStatus::Online as i32,
        available_memory_mb: 8192,
        cpu_usage_percent: 33.5,
        timestamp_unix_ms: 1700000003000,
        ..Default::default()
    };
    assert!(registry.record_heartbeat(hb).await.is_ok());

    let workers = registry.list_workers().await;
    assert_eq!(workers[0].available_memory_mb, 8192);
    assert!((workers[0].cpu_usage_percent - 33.5).abs() < f32::EPSILON);
}
