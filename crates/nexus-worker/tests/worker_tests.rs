use nexus_proto::v1::JobOffer;
use nexus_worker::assignment_handler::WorkerAssignmentHandler;

#[tokio::test]
async fn test_worker_resource_release_after_execution() {
    let handler = WorkerAssignmentHandler::new();
    let offer = JobOffer {
        assignment_id: "a-1".to_string(),
        job_id: "j-1".to_string(),
        workload_id: "wl-1".to_string(),
        job_name: "test".to_string(),
        priority: 1,
        cpu_cores_required: 4,
        ram_mb_required: 2048,
        worker_id: "w-1".to_string(),
    };

    let resp = handler.handle_offer(&offer, 8, 8192).await;
    assert!(resp.accepted);
    assert_eq!(handler.reserved_resources().await, (4, 2048));

    handler.release_resources("a-1").await;
    assert_eq!(handler.reserved_resources().await, (0, 0));
}
