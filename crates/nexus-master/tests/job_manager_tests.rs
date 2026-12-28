use nexus_master::job::{InputFileMetadata, JobStatus, JobSubmission};
use nexus_master::job_manager::JobManager;

fn sample_submission(job_id: Option<&str>, name: &str, priority: u32) -> JobSubmission {
    JobSubmission {
        job_id: job_id.map(str::to_string),
        workload_id: "wl-matrix-mul".to_string(),
        job_name: name.to_string(),
        description: "Test compute job".to_string(),
        priority,
        cpu_cores_required: 4,
        ram_mb_required: 2048,
        input_files: vec![InputFileMetadata {
            filename: "input.bin".to_string(),
            size_bytes: 1024,
            checksum: Some("sha256:abc123".to_string()),
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn test_submit_list_and_duplicate_id_rejected() {
    let jm = JobManager::new();

    let job1 = jm
        .submit_job(sample_submission(Some("job-001"), "first-job", 5))
        .await
        .expect("first job should succeed");
    assert_eq!(job1.job_id, "job-001");
    assert_eq!(job1.status, JobStatus::Queued);
    assert_eq!(job1.input_files.len(), 1);

    // Duplicate ID must be rejected
    let dup = jm
        .submit_job(sample_submission(Some("job-001"), "dup-job", 10))
        .await;
    assert!(dup.is_err(), "duplicate job_id should be rejected");

    // Auto-generated ID should succeed
    let job2 = jm
        .submit_job(sample_submission(None, "auto-id-job", 3))
        .await
        .expect("auto-generated job_id should succeed");
    assert!(!job2.job_id.is_empty());

    let all = jm.list_jobs().await;
    assert_eq!(all.len(), 2);
    assert!(jm.get_job("job-001").await.is_some());
}

#[tokio::test]
async fn test_priority_ordering_and_fifo_tiebreak() {
    let jm = JobManager::new();

    jm.submit_job(sample_submission(Some("low"), "low-prio", 1))
        .await
        .unwrap();
    jm.submit_job(sample_submission(Some("med-1"), "med-first", 5))
        .await
        .unwrap();
    jm.submit_job(sample_submission(Some("high"), "high-prio", 10))
        .await
        .unwrap();
    jm.submit_job(sample_submission(Some("med-2"), "med-second", 5))
        .await
        .unwrap();

    assert_eq!(jm.pop_next_queued().await.unwrap().job_id, "high");
    assert_eq!(jm.pop_next_queued().await.unwrap().job_id, "med-1");
    assert_eq!(jm.pop_next_queued().await.unwrap().job_id, "med-2");
    assert_eq!(jm.pop_next_queued().await.unwrap().job_id, "low");
    assert!(jm.pop_next_queued().await.is_none());
}

#[tokio::test]
async fn test_status_transitions_and_cancel_skips_queue() {
    let jm = JobManager::new();

    jm.submit_job(sample_submission(Some("j-life"), "lifecycle", 5))
        .await
        .unwrap();
    jm.submit_job(sample_submission(Some("j-cancel"), "to-cancel", 10))
        .await
        .unwrap();

    // Cancel high-priority job; pop_next_queued should skip it
    let cancelled = jm.cancel_job("j-cancel").await.unwrap();
    assert_eq!(cancelled.status, JobStatus::Cancelled);
    assert_eq!(jm.pop_next_queued().await.unwrap().job_id, "j-life");

    // Valid lifecycle: QUEUED -> OFFERED -> ASSIGNED -> RUNNING -> COMPLETED
    assert_eq!(
        jm.transition_status("j-life", JobStatus::Offered)
            .await
            .unwrap()
            .status,
        JobStatus::Offered
    );
    assert_eq!(
        jm.transition_status("j-life", JobStatus::Assigned)
            .await
            .unwrap()
            .status,
        JobStatus::Assigned
    );
    assert_eq!(
        jm.transition_status("j-life", JobStatus::Running)
            .await
            .unwrap()
            .status,
        JobStatus::Running
    );
    assert_eq!(
        jm.transition_status("j-life", JobStatus::Completed)
            .await
            .unwrap()
            .status,
        JobStatus::Completed
    );

    // Terminal state cannot transition further
    let invalid = jm.transition_status("j-life", JobStatus::Failed).await;
    assert!(invalid.is_err());
}
