use event_store_memory::{
    InMemoryDelayQueue, InMemoryEventStore, InMemoryIdempotencyStore, InMemoryWorkflowLock,
};
use kernel::RetryPolicy;

#[tokio::test]
async fn the_in_memory_store_keeps_the_event_store_contract() {
    match event_store_contract::verify(|| async { InMemoryEventStore::default() }).await {
        Ok(ran) => assert!(ran > 0),
        Err(failures) => panic!("{failures}"),
    }
}

#[tokio::test]
async fn the_in_memory_store_keeps_event_ids_unique() {
    match event_store_contract::verify_unique_event_ids(|| async { InMemoryEventStore::default() })
        .await
    {
        Ok(ran) => assert!(ran > 0),
        Err(failures) => panic!("{failures}"),
    }
}

#[tokio::test]
async fn the_in_memory_store_keeps_the_idempotency_contract() {
    match event_store_contract::verify_idempotency(|| async { InMemoryIdempotencyStore::default() })
        .await
    {
        Ok(ran) => assert!(ran > 0),
        Err(failures) => panic!("{failures}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_in_memory_lock_keeps_the_workflow_lock_contract() {
    match event_store_contract::verify_workflow_lock(|| async { InMemoryWorkflowLock::default() })
        .await
    {
        Ok(ran) => assert!(ran > 0),
        Err(failures) => panic!("{failures}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_in_memory_queue_keeps_the_delay_queue_contract() {
    match event_store_contract::verify_delay_queue(|| async {
        InMemoryDelayQueue::new(RetryPolicy::CSHARP, || 0.5)
    })
    .await
    {
        Ok(ran) => assert!(ran > 0),
        Err(failures) => panic!("{failures}"),
    }
}
