use std::path::PathBuf;
use std::time::Duration;

use nexus_master::assignment_manager::AssignmentManager;
use nexus_master::job::{JobStatus, JobSubmission};
use nexus_master::job_manager::JobManager;
use nexus_master::registry::WorkerRegistry;
use nexus_master::result_server::handle_result_client;
use nexus_proto::v1::{JobOfferResponse, WorkerRegistration};
use nexus_transfer::protocol::{
    recv_json_frame, send_chunk, send_json_frame, sha256_hex, ChunkAck, FileRole,
    FileTransferHeader, FileTransferHeaderAck, ResultFileEntry, ResultManifest, ResultUploadAck,
    TransferComplete, TransferCompleteAck,
};
use nexus_transfer::storage::MasterResultStorage;
use tokio::net::{TcpListener, TcpStream};

fn temp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("nexus_res_test_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn setup_assigned_job(job_id: &str, worker_id: &str) -> (JobManager, AssignmentManager) {
    let registry = WorkerRegistry::new(3);
    let jm = JobManager::new();
    let am = AssignmentManager::new();

    registry
        .register(WorkerRegistration {
            worker_id: worker_id.to_string(),
            hostname: "host".to_string(),
            os_name: "Windows".to_string(),
            os_version: "11".to_string(),
            cpu_brand: "i7".to_string(),
            cpu_cores: 8,
            total_memory_mb: 16384,
            available_memory_mb: 8192,
            ..Default::default()
        })
        .await
        .unwrap();

    jm.submit_job(JobSubmission {
        job_id: Some(job_id.to_string()),
        workload_id: "matrix_multiplication".to_string(),
        job_name: "matmul".to_string(),
        description: "test".to_string(),
        priority: 5,
        cpu_cores_required: 2,
        ram_mb_required: 512,
        input_files: vec![],
        ..Default::default()
    })
    .await
    .unwrap();

    let job = jm.pop_next_queued().await.unwrap();
    let assign_id = am
        .offer_job_to_eligible_worker(&job, &registry, &jm, Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();

    am.handle_offer_response(
        JobOfferResponse {
            assignment_id: assign_id,
            job_id: job_id.to_string(),
            worker_id: worker_id.to_string(),
            accepted: true,
            reason: "ok".to_string(),
        },
        &jm,
        Duration::from_secs(10),
    )
    .await
    .unwrap();

    jm.transition_status(job_id, JobStatus::Running)
        .await
        .unwrap();

    (jm, am)
}

#[tokio::test]
async fn test_result_upload_multiple_files_and_duplicate_idempotent() {
    let data_dir = temp_dir("multi");
    let (jm, am) = setup_assigned_job("job-res-1", "w-1").await;

    let f1 = b"Matrix Multiplication Result: [[19, 22], [43, 50]]\n";
    let f2 = b"extra-metrics: 12ms\n";
    let manifest = ResultManifest {
        job_id: "job-res-1".to_string(),
        workload_id: "matrix_multiplication".to_string(),
        worker_id: "w-1".to_string(),
        container_id: "ctr-123".to_string(),
        exit_code: 0,
        execution_duration_ms: 12,
        output_files: vec![
            ResultFileEntry {
                filename: "result.txt".to_string(),
                relative_path: "result.txt".to_string(),
                size_bytes: f1.len() as u64,
                sha256: sha256_hex(f1),
            },
            ResultFileEntry {
                filename: "metrics.txt".to_string(),
                relative_path: "metrics.txt".to_string(),
                size_bytes: f2.len() as u64,
                sha256: sha256_hex(f2),
            },
        ],
        completed_at: "2026-12-27T19:20:00Z".to_string(),
        stdout: "Matrix Multiplication Result: [[19, 22], [43, 50]]\n".to_string(),
        stderr: String::new(),
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let storage = MasterResultStorage::new(&data_dir);

    let jm_c = jm.clone();
    let am_c = am.clone();
    let st_c = storage.clone();
    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        handle_result_client(stream, st_c, jm_c, am_c)
            .await
            .unwrap();
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    send_json_frame(&mut client, &manifest).await.unwrap();
    let ack: ResultUploadAck = recv_json_frame(&mut client).await.unwrap();
    assert!(ack.accepted);
    assert!(!ack.already_completed);

    for (entry, bytes) in manifest
        .output_files
        .iter()
        .zip([f1.as_slice(), f2.as_slice()])
    {
        send_json_frame(
            &mut client,
            &FileTransferHeader {
                job_id: "job-res-1".to_string(),
                workload_id: "matrix_multiplication".to_string(),
                role: FileRole::Input,
                relative_path: entry.relative_path.clone(),
                total_size_bytes: entry.size_bytes,
                sha256: entry.sha256.clone(),
                chunk_size: 1024,
            },
        )
        .await
        .unwrap();
        let hdr_ack: FileTransferHeaderAck = recv_json_frame(&mut client).await.unwrap();
        assert!(hdr_ack.accepted);
        send_chunk(&mut client, 0, 0, bytes).await.unwrap();
        let c_ack: ChunkAck = recv_json_frame(&mut client).await.unwrap();
        assert!(c_ack.ok);
        send_json_frame(
            &mut client,
            &TransferComplete {
                total_chunks: 1,
                sha256: entry.sha256.clone(),
            },
        )
        .await
        .unwrap();
        let comp_ack: TransferCompleteAck = recv_json_frame(&mut client).await.unwrap();
        assert!(comp_ack.verified);
    }

    srv.await.unwrap();
    assert_eq!(
        jm.get_job("job-res-1").await.unwrap().status,
        JobStatus::Completed
    );
    assert!(data_dir.join("jobs/job-res-1/results/result.txt").exists());
    assert!(data_dir
        .join("jobs/job-res-1/results/logs/stdout.log")
        .exists());

    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn test_nonzero_exit_code_marks_failed() {
    let data_dir = temp_dir("nonzero");
    let (jm, am) = setup_assigned_job("job-fail-1", "w-1").await;

    let manifest = ResultManifest {
        job_id: "job-fail-1".to_string(),
        workload_id: "matrix_multiplication".to_string(),
        worker_id: "w-1".to_string(),
        container_id: "ctr-fail".to_string(),
        exit_code: 1,
        execution_duration_ms: 5,
        output_files: vec![],
        completed_at: "2026-12-27T19:20:00Z".to_string(),
        stdout: String::new(),
        stderr: "segfault".to_string(),
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let storage = MasterResultStorage::new(&data_dir);

    let jm_c = jm.clone();
    let am_c = am.clone();
    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        handle_result_client(stream, storage, jm_c, am_c).await
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    send_json_frame(&mut client, &manifest).await.unwrap();
    let ack: ResultUploadAck = recv_json_frame(&mut client).await.unwrap();
    assert!(ack.accepted);

    let res = srv.await.unwrap();
    assert!(res.is_err());
    assert_eq!(
        jm.get_job("job-fail-1").await.unwrap().status,
        JobStatus::Failed
    );

    let _ = std::fs::remove_dir_all(&data_dir);
}
