use event_store_memory::InMemoryEventStore;

#[tokio::test]
async fn the_in_memory_store_keeps_the_event_store_contract() {
    match event_store_contract::verify(|| async { InMemoryEventStore::default() }).await {
        Ok(ran) => assert!(ran > 0),
        Err(failures) => panic!("{failures}"),
    }
}
