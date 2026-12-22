//! The promises every workflow lock keeps: one holder per key, keys independent of each other,
//! and a key free again once released or dropped.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use kernel::WorkflowLock;
use tokio::time::{sleep, timeout};

// Long enough that a second holder that could get in would have; short enough to keep the suite
// quick. A holder that should get in at once is allowed far longer, so a slow machine never fails
// a case that holds.
const STILL_WAITING: Duration = Duration::from_millis(300);
const AT_ONCE: Duration = Duration::from_secs(10);

const KEY: i64 = 5_513_905_857_114_058_257;
const OTHER_KEY: i64 = -4_943_299_616_678_138_009;

pub(crate) async fn a_held_key_keeps_the_next_holder_waiting_until_it_is_released<
    L: WorkflowLock + 'static,
>(
    lock: L,
) {
    let lock = Arc::new(lock);
    let first = lock.hold(KEY).await.unwrap();
    let waiting = {
        let lock = Arc::clone(&lock);
        tokio::spawn(async move { lock.hold(KEY).await.unwrap() })
    };

    sleep(STILL_WAITING).await;
    assert!(
        !waiting.is_finished(),
        "a second holder got in while the key was held"
    );

    lock.release(first).await.unwrap();
    let second = timeout(AT_ONCE, waiting)
        .await
        .expect("the next holder got in once the key was released")
        .unwrap();
    lock.release(second).await.unwrap();
}

pub(crate) async fn different_keys_are_held_at_once<L: WorkflowLock>(lock: L) {
    let first = lock.hold(KEY).await.unwrap();

    let other = timeout(AT_ONCE, lock.hold(OTHER_KEY))
        .await
        .expect("another key is held while the first is")
        .unwrap();

    lock.release(other).await.unwrap();
    lock.release(first).await.unwrap();
}

pub(crate) async fn a_released_key_is_held_again_at_once<L: WorkflowLock>(lock: L) {
    let first = lock.hold(KEY).await.unwrap();
    lock.release(first).await.unwrap();

    let again = timeout(AT_ONCE, lock.hold(KEY))
        .await
        .expect("a released key is free")
        .unwrap();

    lock.release(again).await.unwrap();
}

pub(crate) async fn dropping_a_held_key_lets_the_next_holder_in<L: WorkflowLock>(lock: L) {
    // A holder that fails between holding and releasing drops what it holds. The key must not
    // stay held for good.
    let first = lock.hold(KEY).await.unwrap();
    drop(first);

    let again = timeout(AT_ONCE, lock.hold(KEY))
        .await
        .expect("a dropped key is free")
        .unwrap();

    lock.release(again).await.unwrap();
}

pub(crate) async fn holders_of_one_key_take_turns<L: WorkflowLock + 'static>(lock: L) {
    let lock = Arc::new(lock);
    let inside = Arc::new(AtomicBool::new(false));
    let turns = Arc::new(AtomicU32::new(0));
    let holders: Vec<_> = (0..8)
        .map(|_| {
            let (lock, inside, turns) =
                (Arc::clone(&lock), Arc::clone(&inside), Arc::clone(&turns));
            tokio::spawn(async move {
                let held = lock.hold(KEY).await.unwrap();
                assert!(
                    !inside.swap(true, Ordering::SeqCst),
                    "two holders were inside at once"
                );
                // Hold across an await, as a delivery holds the lock across its writes.
                sleep(Duration::from_millis(10)).await;
                inside.store(false, Ordering::SeqCst);
                turns.fetch_add(1, Ordering::SeqCst);
                lock.release(held).await.unwrap();
            })
        })
        .collect();

    for holder in holders {
        timeout(AT_ONCE, holder)
            .await
            .expect("every holder got its turn")
            .unwrap();
    }

    assert_eq!(turns.load(Ordering::SeqCst), 8);
}
