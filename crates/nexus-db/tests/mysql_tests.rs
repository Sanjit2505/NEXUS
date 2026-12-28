use std::collections::HashMap;
use std::sync::Arc;

use nexus_db::NexusRepository;

#[tokio::test]
async fn test_mysql_persistence_lifecycle_and_recovery() {
    let Ok(url) = std::env::var("NEXUS_TEST_DATABASE_URL") else {
        println!("Skipping MySQL integration test: NEXUS_TEST_DATABASE_URL not set");
        return;
    };

    let repo = NexusRepository::connect(&url).await.unwrap();
    repo.run_migrations().await.unwrap();

    let user_id = repo
        .create_user(
            &format!("op-{}@nexus.local", uuid::Uuid::new_v4()),
            "$argon2id$v=19$m=19456,t=2,p=1$fakehash",
            "operator",
        )
        .await
        .unwrap();
    let _project_id = repo.create_project("demo-project", user_id).await.unwrap();

    let worker_id = format!("my-w-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    repo.upsert_worker(
        &worker_id,
        "my-host",
        "Windows",
        "11",
        "x86_64",
        8,
        16384,
        true,
        &["docker".to_string()],
        "ONLINE",
    )
    .await
    .unwrap();

    let job_id = format!("my-j-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    repo.insert_job(
        &job_id,
        Some("batch-1"),
        "matrix_multiplication",
        "my-test",
        "db test",
        5,
        2,
        512,
        &["-b".to_string(), "scene.blend".to_string()],
        &HashMap::new(),
        &[],
        "RUNNING",
    )
    .await
    .unwrap();

    repo.record_scheduling_decision(
        &job_id,
        Some(&worker_id),
        "min-min",
        Some("v4"),
        Some(&[0.2, 0.3, 0.1, 0.4, 0.5]),
    )
    .await
    .unwrap();

    repo.record_job_result(
        &job_id,
        &worker_id,
        "output/result.txt",
        "/data/results/result.txt",
        "deadbeef",
        128,
    )
    .await
    .unwrap();

    let recovered = repo.recover_interrupted_jobs().await.unwrap();
    assert!(recovered.contains(&job_id));
}

#[tokio::test]
async fn test_mysql_duplicate_worker_upsert_and_duplicate_job_rejected() {
    let Ok(url) = std::env::var("NEXUS_TEST_DATABASE_URL") else {
        println!("Skipping MySQL integration test: NEXUS_TEST_DATABASE_URL not set");
        return;
    };

    let repo = NexusRepository::connect(&url).await.unwrap();
    repo.run_migrations().await.unwrap();

    let worker_id = format!("my-dup-w-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    repo.upsert_worker(
        &worker_id,
        "host-a",
        "Windows",
        "11",
        "x86_64",
        4,
        8192,
        true,
        &["docker".to_string()],
        "ONLINE",
    )
    .await
    .unwrap();
    // Upsert same worker_id with updated status -> succeeds idempotently
    repo.upsert_worker(
        &worker_id,
        "host-a",
        "Windows",
        "11",
        "x86_64",
        4,
        8192,
        true,
        &["docker".to_string()],
        "OFFLINE",
    )
    .await
    .unwrap();

    let job_id = format!("my-dup-j-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    repo.insert_job(
        &job_id,
        None,
        "matrix_multiplication",
        "dup-test",
        "",
        1,
        1,
        256,
        &[],
        &HashMap::new(),
        &[],
        "QUEUED",
    )
    .await
    .unwrap();
    // Duplicate job_id must be rejected
    assert!(repo
        .insert_job(
            &job_id,
            None,
            "matrix_multiplication",
            "dup-test",
            "",
            1,
            1,
            256,
            &[],
            &HashMap::new(),
            &[],
            "QUEUED",
        )
        .await
        .is_err());
}

#[tokio::test]
async fn test_mysql_concurrent_recovery_no_double_recovery() {
    let Ok(url) = std::env::var("NEXUS_TEST_DATABASE_URL") else {
        println!("Skipping MySQL integration test: NEXUS_TEST_DATABASE_URL not set");
        return;
    };

    let repo = Arc::new(NexusRepository::connect(&url).await.unwrap());
    repo.run_migrations().await.unwrap();

    let job_id = format!("my-race-j-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    repo.insert_job(
        &job_id,
        None,
        "matrix_multiplication",
        "race-test",
        "",
        1,
        1,
        256,
        &[],
        &HashMap::new(),
        &[],
        "RUNNING",
    )
    .await
    .unwrap();

    let r1 = repo.clone();
    let r2 = repo.clone();
    let (res1, res2) = tokio::join!(
        tokio::spawn(async move { r1.recover_interrupted_jobs().await.unwrap() }),
        tokio::spawn(async move { r2.recover_interrupted_jobs().await.unwrap() }),
    );
    let count1 = res1.unwrap().iter().filter(|id| *id == &job_id).count();
    let count2 = res2.unwrap().iter().filter(|id| *id == &job_id).count();
    assert_eq!(count1 + count2, 1);
}

#[tokio::test]
async fn test_mysql_connection_failure_graceful_error() {
    let res = NexusRepository::connect("mysql://invalid:invalid@127.0.0.1:33999/nonexistent").await;
    assert!(res.is_err());
}
