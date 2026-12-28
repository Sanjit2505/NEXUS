use std::path::PathBuf;

use nexus_master::transfer_server::send_single_file;
use nexus_master::workload_registry::{WorkloadManifest, WorkloadRegistry};
use nexus_transfer::protocol::{
    file_sha256_hex, sanitize_relative_path, send_json_frame, sha256_hex, FileRole,
    FileTransferHeader, FileTransferHeaderAck,
};
use nexus_transfer::storage::WorkloadStorageManager;
use tokio::net::{TcpListener, TcpStream};

fn temp_test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("nexus_test_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn test_workload_registration_and_load_from_directory() {
    let reg = WorkloadRegistry::new();
    let count = reg.load_from_directory("../../workloads").await.unwrap();
    assert!(
        count >= 1,
        "Expected at least matrix_multiplication workload"
    );

    let wl = reg.get_workload("matrix_multiplication").await.unwrap();
    assert_eq!(wl.workload_name, "Matrix Multiplication");
    assert!(!wl.executable_sha256.is_empty());

    // Manual registration
    reg.register_workload(WorkloadManifest {
        workload_id: "custom-wl".to_string(),
        workload_name: "Custom".to_string(),
        version: "0.1.0".to_string(),
        description: "Custom workload".to_string(),
        supported_operating_systems: vec!["Windows".to_string()],
        supported_architectures: vec!["x86_64".to_string()],
        executable_path: "bin/app.exe".to_string(),
        executable_sha256: "deadbeef".to_string(),
        input_files: vec![],
        total_size_bytes: 100,
        cpu_cores_required: 1,
        ram_mb_required: 128,
        gpu_required: None,
        package_dir: PathBuf::from("."),
    })
    .await
    .unwrap();
    assert_eq!(reg.list_workloads().await.len(), count + 1);
}

#[test]
fn test_path_traversal_prevention() {
    assert!(sanitize_relative_path("../secret.txt").is_err());
    assert!(sanitize_relative_path("inputs/../../secret.txt").is_err());
    assert!(sanitize_relative_path("/etc/passwd").is_err());
    assert!(sanitize_relative_path("C:\\Windows\\System32\\cmd.exe").is_err());
    assert!(sanitize_relative_path("").is_err());
    assert!(sanitize_relative_path("windows-x86_64/executable.exe").is_ok());
}

#[tokio::test]
async fn test_chunked_file_transfer_and_large_file() {
    let src_dir = temp_test_dir("large_src");
    let dst_dir = temp_test_dir("large_dst");
    let src_file = src_dir.join("large_input.bin");

    // 1 MB deterministic payload
    let data: Vec<u8> = (0..(1024 * 1024)).map(|i| (i % 251) as u8).collect();
    tokio::fs::write(&src_file, &data).await.unwrap();
    let expected_sha = sha256_hex(&data);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let storage = WorkloadStorageManager::new(&dst_dir);
    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        storage.receive_file(&mut stream).await.unwrap()
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    send_single_file(
        &mut client,
        "job-large",
        "wl-large",
        FileRole::Input,
        "inputs/large_input.bin",
        &src_file,
        32 * 1024,
    )
    .await
    .unwrap();

    let saved_path = server_task.await.unwrap();
    let (saved_size, saved_sha) = file_sha256_hex(&saved_path).await.unwrap();
    assert_eq!(saved_size, 1024 * 1024);
    assert_eq!(saved_sha, expected_sha);

    let _ = std::fs::remove_dir_all(&src_dir);
    let _ = std::fs::remove_dir_all(&dst_dir);
}

#[tokio::test]
async fn test_corrupted_file_rejected_and_cleaned_up() {
    let src_dir = temp_test_dir("corrupt_src");
    let dst_dir = temp_test_dir("corrupt_dst");
    let src_file = src_dir.join("data.bin");
    let data = b"valid payload bytes".to_vec();
    tokio::fs::write(&src_file, &data).await.unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let storage = WorkloadStorageManager::new(&dst_dir);
    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        storage.receive_file(&mut stream).await
    });

    // Manually send a header with a wrong SHA-256
    let mut client = TcpStream::connect(addr).await.unwrap();
    send_json_frame(
        &mut client,
        &FileTransferHeader {
            job_id: "job-corrupt".to_string(),
            workload_id: "wl-corrupt".to_string(),
            role: FileRole::Input,
            relative_path: "inputs/data.bin".to_string(),
            total_size_bytes: data.len() as u64,
            sha256: "0000000000000000000000000000000000000000000000000000000000000000".to_string(),
            chunk_size: 1024,
        },
    )
    .await
    .unwrap();
    let ack: FileTransferHeaderAck = nexus_transfer::protocol::recv_json_frame(&mut client)
        .await
        .unwrap();
    assert!(ack.accepted);

    nexus_transfer::protocol::send_chunk(&mut client, 0, 0, &data)
        .await
        .unwrap();
    let _: nexus_transfer::protocol::ChunkAck =
        nexus_transfer::protocol::recv_json_frame(&mut client)
            .await
            .unwrap();
    send_json_frame(
        &mut client,
        &nexus_transfer::protocol::TransferComplete {
            total_chunks: 1,
            sha256: sha256_hex(&data),
        },
    )
    .await
    .unwrap();

    let res = server_task.await.unwrap();
    assert!(res.is_err(), "Corrupted file must be rejected");

    let part_file = dst_dir.join("jobs/job-corrupt/wl-corrupt/inputs/data.bin.part");
    assert!(
        !part_file.exists(),
        "Incomplete .part file must be cleaned up"
    );

    let _ = std::fs::remove_dir_all(&src_dir);
    let _ = std::fs::remove_dir_all(&dst_dir);
}

#[tokio::test]
async fn test_interrupted_transfer_recovery_resumes() {
    let src_dir = temp_test_dir("resume_src");
    let dst_dir = temp_test_dir("resume_dst");
    let src_file = src_dir.join("resume.bin");
    let data = b"0123456789ABCDEF".to_vec();
    tokio::fs::write(&src_file, &data).await.unwrap();

    // Pre-populate partial .part file with first 6 bytes
    let part_dir = dst_dir.join("jobs/job-res/wl-res/inputs");
    tokio::fs::create_dir_all(&part_dir).await.unwrap();
    tokio::fs::write(part_dir.join("resume.bin.part"), &data[..6])
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let storage = WorkloadStorageManager::new(&dst_dir);
    let server_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        storage.receive_file(&mut stream).await.unwrap()
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    send_single_file(
        &mut client,
        "job-res",
        "wl-res",
        FileRole::Input,
        "inputs/resume.bin",
        &src_file,
        4,
    )
    .await
    .unwrap();

    let saved = server_task.await.unwrap();
    let (size, sha) = file_sha256_hex(&saved).await.unwrap();
    assert_eq!(size, data.len() as u64);
    assert_eq!(sha, sha256_hex(&data));

    let _ = std::fs::remove_dir_all(&src_dir);
    let _ = std::fs::remove_dir_all(&dst_dir);
}

#[tokio::test]
async fn test_multiple_workers_transfer_independently() {
    let src_dir = temp_test_dir("multi_src");
    let dst1 = temp_test_dir("multi_w1");
    let dst2 = temp_test_dir("multi_w2");

    let file1 = src_dir.join("f1.bin");
    let file2 = src_dir.join("f2.bin");
    tokio::fs::write(&file1, b"worker-one-payload")
        .await
        .unwrap();
    tokio::fs::write(&file2, b"worker-two-payload")
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let s1 = WorkloadStorageManager::new(&dst1);
    let s2 = WorkloadStorageManager::new(&dst2);

    let recv_task = tokio::spawn(async move {
        let (mut st1, _) = listener.accept().await.unwrap();
        let (mut st2, _) = listener.accept().await.unwrap();
        let (r1, r2) = tokio::join!(s1.receive_file(&mut st1), s2.receive_file(&mut st2));
        (r1.unwrap(), r2.unwrap())
    });

    let mut c1 = TcpStream::connect(addr).await.unwrap();
    let mut c2 = TcpStream::connect(addr).await.unwrap();

    let (t1, t2) = tokio::join!(
        send_single_file(
            &mut c1,
            "j1",
            "wl1",
            FileRole::Input,
            "inputs/f1.bin",
            &file1,
            8
        ),
        send_single_file(
            &mut c2,
            "j2",
            "wl2",
            FileRole::Input,
            "inputs/f2.bin",
            &file2,
            8
        ),
    );
    t1.unwrap();
    t2.unwrap();

    let (p1, p2) = recv_task.await.unwrap();
    assert_eq!(tokio::fs::read(p1).await.unwrap(), b"worker-one-payload");
    assert_eq!(tokio::fs::read(p2).await.unwrap(), b"worker-two-payload");

    let _ = std::fs::remove_dir_all(&src_dir);
    let _ = std::fs::remove_dir_all(&dst1);
    let _ = std::fs::remove_dir_all(&dst2);
}
