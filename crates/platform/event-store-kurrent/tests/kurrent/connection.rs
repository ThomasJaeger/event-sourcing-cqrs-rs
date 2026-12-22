//! The connection when the server is away, slow or asks who is calling. A check that fails drops
//! its node, which removes the container too.

use std::time::{Duration, Instant};

use event_store_kurrent::{KurrentError, KurrentEventStore, SubscriptionError};
use kernel::{AppendError, EventStore, ReadError, error_chain};
use kurrent_testing::KurrentNode;

use super::subscription::{Bus, Checkpoint, follow};
use super::{connect, events, install_ring, order};

/// Tries until `attempt` answers, for a server that takes its time to come back.
async fn until_answered<T, E: std::fmt::Debug>(
    mut attempt: impl AsyncFnMut() -> Result<T, E>,
) -> T {
    let started = Instant::now();
    loop {
        match attempt().await {
            Ok(answer) => return answer,
            Err(error) if started.elapsed() > Duration::from_secs(40) => {
                panic!("no answer: {error:?}")
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_outlives_a_server_that_goes_away_and_comes_back() {
    install_ring();
    let node = KurrentNode::start_restartable().await.unwrap();
    let connected = connect(node.connection_string());
    let store = KurrentEventStore::new(connected.clone());
    let stream = order();
    store.append(&stream, 0, &events(&stream, 2)).await.unwrap();
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());

    // The server goes while the subscription follows it, and the subscription says so.
    let stopping = async {
        while checkpoint.delivered_positions().len() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        node.pause().await.unwrap();
    };
    let (ended, ()) = tokio::join!(follow(&connected, &checkpoint, &bus, || false), stopping,);
    assert!(
        matches!(ended, Some(SubscriptionError::Subscription(_))),
        "{ended:?}"
    );

    // Another subscription starts while the server is away. Its client finds no server, gives up and
    // never looks again, and nothing else uses its connection to notice.
    let followed = connect(node.connection_string());
    let ended = follow(&followed, &checkpoint, &bus, || false).await;
    assert!(
        matches!(ended, Some(SubscriptionError::Subscription(_))),
        "{ended:?}"
    );

    // One host was connected before, and another starts while the server is away.
    let early = connect(node.connection_string());
    for connection in [&connected, &early] {
        let read = KurrentEventStore::new(connection.clone())
            .read_all(0, 10)
            .await;
        assert!(matches!(read, Err(ReadError::Storage(_))), "{read:?}");
    }
    // A third only ever reads streams and a fourth only writes, so the one call each makes is what
    // has to give up the lost client.
    let reader = KurrentEventStore::new(connect(node.connection_string()));
    let read = reader.read_stream(&stream, 0).await;
    assert!(matches!(read, Err(ReadError::Storage(_))), "{read:?}");
    let writer = KurrentEventStore::new(connect(node.connection_string()));
    let written = order();
    let refused = writer.append(&written, 0, &events(&written, 1)).await;
    assert!(
        matches!(refused, Err(AppendError::Storage(_))),
        "{refused:?}"
    );

    node.resume().await.unwrap();
    for connection in [&connected, &early] {
        let store = KurrentEventStore::new(connection.clone());
        let log = until_answered(async || store.read_all(0, 10).await).await;
        assert_eq!(log.len(), 2);
    }

    let read = until_answered(async || reader.read_stream(&stream, 0).await).await;
    assert_eq!(read.len(), 2);

    // The others write again, and the subscription goes on where it was.
    until_answered(async || writer.append(&written, 0, &events(&written, 1)).await).await;
    let later = order();
    let store = KurrentEventStore::new(early);
    until_answered(async || store.append(&later, 0, &events(&later, 1)).await).await;
    let ended = follow(&followed, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 4
    })
    .await;
    assert!(ended.is_none(), "{ended:?}");
    assert_eq!(bus.offered().len(), 4);
    node.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_asks_who_is_calling_is_signed_in_to() {
    install_ring();
    let node = KurrentNode::start_secure().await.unwrap();
    let signed_in = node.connection_string();
    let connection = connect(signed_in);
    let store = KurrentEventStore::new(connection.clone());
    let stream = order();
    let batch = events(&stream, 2);
    // The node makes its first users a moment after it starts serving.
    until_answered(async || store.append(&stream, 0, &batch).await).await;
    assert_eq!(store.read_stream(&stream, 0).await.unwrap().len(), 2);
    assert_eq!(store.read_all(0, 10).await.unwrap().len(), 2);
    let (checkpoint, bus) = (Checkpoint::default(), Bus::default());
    let ended = follow(&connection, &checkpoint, &bus, || {
        checkpoint.delivered_positions().len() == 2
    })
    .await;
    assert!(ended.is_none(), "{ended:?}");
    event_store_kurrent::dispatch_health(&connection, 0, None)
        .await
        .unwrap();

    for refused in [
        signed_in.replace("changeit", "wrong"),
        signed_in.replace("admin:changeit@", ""),
    ] {
        let store = KurrentEventStore::new(connect(&refused));
        // Neither may pass for a log or a stream that holds nothing.
        for read in [
            store.read_all(0, 10).await,
            store.read_stream(&stream, 0).await,
        ] {
            assert_eq!(
                error_chain(&read.unwrap_err()),
                "the event store failed during a read: the request to KurrentDB failed: \
                 Access denied error"
            );
        }
    }
    // The node's own certificate is not one a machine trusts.
    let read = KurrentEventStore::new(connect(
        &signed_in.replace("tlsVerifyCert=false", "tls=true"),
    ))
    .read_all(0, 10)
    .await;
    assert!(read.is_err(), "{read:?}");
    node.stop().await.unwrap();
}

// The operating system takes the connection into the listener's backlog and nothing ever answers.
#[tokio::test]
async fn an_append_a_silent_server_never_answers_ends_at_its_deadline() {
    install_ring();
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let store = KurrentEventStore::new(connect(&format!(
        "esdb://{}?tls=false&defaultDeadline=300",
        silent.local_addr().unwrap()
    )));
    let stream = order();
    let started = Instant::now();

    let appended = store.append(&stream, 0, &events(&stream, 1)).await;

    let waited = started.elapsed();
    match appended {
        Err(AppendError::Storage(error)) => {
            let error = error.downcast::<KurrentError>().unwrap();
            assert!(matches!(*error, KurrentError::TimedOut(_)), "{error:?}");
        }
        other => panic!("{other:?}"),
    }
    assert!(waited >= Duration::from_millis(300), "{waited:?}");
    assert!(waited < Duration::from_secs(3), "{waited:?}");
    drop(silent);
}

#[test]
fn the_checkpoint_is_the_row_csharp_keeps() {
    assert_eq!(
        event_store_kurrent::DISPATCH_CHECKPOINT,
        "kurrent-subscription-dispatch"
    );
}
