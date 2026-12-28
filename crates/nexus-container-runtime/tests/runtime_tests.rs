use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

use nexus_container_runtime::docker::DockerRuntime;
use nexus_container_runtime::manifest::ContainerWorkloadManifest;
use nexus_container_runtime::runtime::{ContainerSpec, MockWorkloadRuntime, WorkloadRuntime};

fn sample_manifest() -> ContainerWorkloadManifest {
    ContainerWorkloadManifest {
        workload_id: "matrix_multiplication".to_string(),
        workload_version: "1.0.0".to_string(),
        image_name: "nexus-matrix_multiplication".to_string(),
        image_tag: "latest".to_string(),
        image_digest: "sha256:0123456789abcdef0123456789abcdef".to_string(),
        supported_operating_systems: vec!["Linux".to_string(), "Windows".to_string()],
        supported_architectures: vec!["x86_64".to_string()],
        cpu_cores_required: 2,
        ram_mb_required: 512,
        gpu_required: None,
        entrypoint: None,
        command_args: vec![],
        env_vars: vec!["NEXUS_MODE=prod".to_string()],
        input_dir: "/nexus/input".to_string(),
        output_dir: "/nexus/output".to_string(),
        execution_timeout_secs: 60,
    }
}

#[test]
fn test_manifest_validation_and_allowlist() {
    let m = sample_manifest();
    let mut allow = HashSet::new();
    allow.insert("nexus-matrix_multiplication:latest".to_string());
    assert!(m.validate(Some(&allow)).is_ok());

    let mut unapproved = m.clone();
    unapproved.image_name = "untrusted/evil".to_string();
    assert!(unapproved.validate(Some(&allow)).is_err());

    let mut bad_digest = m.clone();
    bad_digest.image_digest = "md5:1234".to_string();
    assert!(bad_digest.validate(None).is_err());

    let mut bad_env = m.clone();
    bad_env.env_vars = vec!["DOCKER_HOST=tcp://127.0.0.1:2375".to_string()];
    assert!(bad_env.validate(None).is_err());

    let mut bad_mount = m.clone();
    bad_mount.input_dir = "/var/run/docker.sock".to_string();
    assert!(bad_mount.validate(None).is_err());
}

#[test]
fn test_container_host_config_limits_and_security() {
    let spec = ContainerSpec {
        job_id: "job-1".to_string(),
        workload_id: "wl-1".to_string(),
        image_ref: "nexus-matrix_multiplication:latest".to_string(),
        expected_digest: "sha256:abc".to_string(),
        cpu_cores: 2,
        ram_mb: 512,
        entrypoint: None,
        command_args: vec![],
        env_vars: vec![],
        host_input_dir: PathBuf::from("/tmp/in"),
        host_output_dir: PathBuf::from("/tmp/out"),
        container_input_dir: "/nexus/input".to_string(),
        container_output_dir: "/nexus/output".to_string(),
        timeout: Duration::from_secs(60),
    };

    let hc = DockerRuntime::build_host_config(&spec);
    assert_eq!(hc.cpu_period, Some(100_000));
    assert_eq!(hc.cpu_quota, Some(200_000));
    assert_eq!(hc.memory, Some(512 * 1024 * 1024));
    assert_eq!(hc.privileged, Some(false));
    assert_eq!(hc.network_mode.as_deref(), Some("none"));
}

#[tokio::test]
async fn test_mock_runtime_availability_digest_and_exit() {
    let rt = MockWorkloadRuntime::new(true);
    let info = rt.check_availability().await.unwrap();
    assert_eq!(info.os_type, "linux");

    rt.images.lock().await.insert(
        "nexus-matrix_multiplication:latest".to_string(),
        "sha256:deadbeef".to_string(),
    );
    assert!(rt
        .verify_image_digest("nexus-matrix_multiplication:latest", "sha256:deadbeef")
        .await
        .unwrap());
    assert!(!rt
        .verify_image_digest("nexus-matrix_multiplication:latest", "sha256:wrong")
        .await
        .unwrap());

    let spec = ContainerSpec {
        job_id: "job-mock".to_string(),
        workload_id: "matrix_multiplication".to_string(),
        image_ref: "nexus-matrix_multiplication:latest".to_string(),
        expected_digest: "sha256:deadbeef".to_string(),
        cpu_cores: 1,
        ram_mb: 256,
        entrypoint: None,
        command_args: vec![],
        env_vars: vec![],
        host_input_dir: PathBuf::from("in"),
        host_output_dir: PathBuf::from("out"),
        container_input_dir: "/nexus/input".to_string(),
        container_output_dir: "/nexus/output".to_string(),
        timeout: Duration::from_secs(5),
    };

    let cid = rt.create_and_start(&spec).await.unwrap();
    let res = rt
        .wait_and_collect(&cid, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(res.exit_code, 0);
    assert!(!res.timed_out);
}

#[tokio::test]
async fn test_mock_runtime_timeout_and_cancellation_cleanup() {
    let mut rt = MockWorkloadRuntime::new(true);
    rt.simulated_delay_ms = 200;

    let res = rt
        .wait_and_collect("mock-ctr-timeout", Duration::from_millis(30))
        .await
        .unwrap();
    assert!(res.timed_out);
    assert_eq!(res.exit_code, -1);

    let stopped = rt.stopped_containers.lock().await;
    assert!(stopped.contains(&"mock-ctr-timeout".to_string()));
}
