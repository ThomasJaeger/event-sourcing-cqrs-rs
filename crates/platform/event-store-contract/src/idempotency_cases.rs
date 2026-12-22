//! The promises every idempotency store keeps: the answers C#'s claim statements and completion
//! insert give, for every order of claims and completions a key can see.

use std::sync::Arc;

use kernel::{CommandClaim, CommandKey, IdempotencyStore, TenantId};
use uuid::Uuid;

fn key(text: &str) -> CommandKey {
    CommandKey::new(text).unwrap()
}

// A fingerprint's shape, distinct per letter.
fn print(letter: char) -> String {
    format!("v1:{}", letter.to_string().repeat(64))
}

fn bound(letter: char, completed: bool) -> CommandClaim {
    CommandClaim {
        fingerprint: Some(print(letter)),
        completed,
    }
}

fn other_tenant() -> TenantId {
    TenantId::new(Uuid::new_v4()).unwrap()
}

pub(crate) async fn a_first_claim_binds_the_key_to_its_fingerprint<S: IdempotencyStore>(store: S) {
    let claim = store
        .claim(TenantId::DEFAULT, &key("k"), &print('A'))
        .await
        .unwrap();

    assert_eq!(claim, bound('A', false));
}

pub(crate) async fn every_later_claim_answers_with_the_first_binding<S: IdempotencyStore>(
    store: S,
) {
    store
        .claim(TenantId::DEFAULT, &key("k"), &print('A'))
        .await
        .unwrap();

    for letter in ['B', 'A', 'C'] {
        let claim = store
            .claim(TenantId::DEFAULT, &key("k"), &print(letter))
            .await
            .unwrap();
        assert_eq!(claim, bound('A', false), "claimed again with {letter}");
    }
}

pub(crate) async fn a_completion_is_recorded_once<S: IdempotencyStore>(store: S) {
    store
        .claim(TenantId::DEFAULT, &key("k"), &print('A'))
        .await
        .unwrap();

    let first = store
        .record_completion(TenantId::DEFAULT, &key("k"), "PlaceOrder")
        .await
        .unwrap();
    let second = store
        .record_completion(TenantId::DEFAULT, &key("k"), "PlaceOrder")
        .await
        .unwrap();

    assert!(first, "the first completion is recorded");
    assert!(!second, "a second completion records nothing");
}

pub(crate) async fn a_claim_after_the_completion_reports_it_with_the_binding<
    S: IdempotencyStore,
>(
    store: S,
) {
    store
        .claim(TenantId::DEFAULT, &key("k"), &print('A'))
        .await
        .unwrap();
    store
        .record_completion(TenantId::DEFAULT, &key("k"), "PlaceOrder")
        .await
        .unwrap();

    let claim = store
        .claim(TenantId::DEFAULT, &key("k"), &print('B'))
        .await
        .unwrap();

    assert_eq!(claim, bound('A', true));
}

pub(crate) async fn a_key_completed_before_any_claim_binds_to_no_fingerprint<
    S: IdempotencyStore,
>(
    store: S,
) {
    // A completion recorded before claims kept fingerprints, as C# wrote them before its
    // migration 0031. Nothing can verify a retry against it, and claiming never binds it later.
    store
        .record_completion(TenantId::DEFAULT, &key("k"), "PlaceOrder")
        .await
        .unwrap();

    for letter in ['A', 'B'] {
        let claim = store
            .claim(TenantId::DEFAULT, &key("k"), &print(letter))
            .await
            .unwrap();
        assert_eq!(
            claim,
            CommandClaim {
                fingerprint: None,
                completed: true
            },
            "claimed with {letter}"
        );
    }
}

pub(crate) async fn a_completion_belongs_to_its_key<S: IdempotencyStore>(store: S) {
    store
        .claim(TenantId::DEFAULT, &key("first"), &print('A'))
        .await
        .unwrap();
    store
        .record_completion(TenantId::DEFAULT, &key("first"), "PlaceOrder")
        .await
        .unwrap();

    let claim = store
        .claim(TenantId::DEFAULT, &key("second"), &print('B'))
        .await
        .unwrap();

    assert_eq!(claim, bound('B', false));
}

pub(crate) async fn a_key_belongs_to_its_tenant<S: IdempotencyStore>(store: S) {
    let tenant = other_tenant();
    store
        .claim(TenantId::DEFAULT, &key("k"), &print('A'))
        .await
        .unwrap();
    store
        .record_completion(TenantId::DEFAULT, &key("k"), "PlaceOrder")
        .await
        .unwrap();

    let claim = store.claim(tenant, &key("k"), &print('B')).await.unwrap();
    let recorded = store
        .record_completion(tenant, &key("k"), "PlaceOrder")
        .await
        .unwrap();

    assert_eq!(claim, bound('B', false));
    assert!(recorded, "the other tenant's completion is its own");
}

pub(crate) async fn keys_match_exactly<S: IdempotencyStore>(store: S) {
    // No folding of case, no trimming, no normalization: text outside ASCII and a key at the
    // limit are kept and matched byte for byte.
    let longest = "é".repeat(100);
    let keys = [
        ("order-1", 'A'),
        ("Order-1", 'B'),
        ("order-1 ", 'C'),
        (" order-1", 'D'),
        ("caf\u{e9}", 'E'),
        ("cafe\u{301}", 'F'),
        ("ключ-😀", 'G'),
        (longest.as_str(), 'H'),
    ];
    for (text, letter) in keys {
        store
            .claim(TenantId::DEFAULT, &key(text), &print(letter))
            .await
            .unwrap();
    }

    for (text, letter) in keys {
        let claim = store
            .claim(TenantId::DEFAULT, &key(text), &print('Z'))
            .await
            .unwrap();
        assert_eq!(claim, bound(letter, false), "{text:?}");
    }
}

pub(crate) async fn concurrent_claims_agree_on_one_binding<S: IdempotencyStore + 'static>(
    store: S,
) {
    let store = Arc::new(store);
    let letters = ['A', 'B', 'C', 'D', 'E', 'F', 'G', 'H'];
    let claims = letters.map(|letter| {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            store
                .claim(TenantId::DEFAULT, &key("raced"), &print(letter))
                .await
                .unwrap()
        })
    });

    let mut answers = Vec::new();
    for claim in claims {
        answers.push(claim.await.unwrap());
    }

    let first = answers[0].clone();
    assert!(
        letters.iter().any(|letter| first == bound(*letter, false)),
        "{first:?} is not one of the claimed fingerprints"
    );
    assert!(answers.iter().all(|answer| *answer == first), "{answers:?}");
}

pub(crate) async fn concurrent_completions_record_once<S: IdempotencyStore + 'static>(store: S) {
    let store = Arc::new(store);
    store
        .claim(TenantId::DEFAULT, &key("raced"), &print('A'))
        .await
        .unwrap();
    let completions = [0; 8].map(|_| {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            store
                .record_completion(TenantId::DEFAULT, &key("raced"), "PlaceOrder")
                .await
                .unwrap()
        })
    });

    let mut recorded = 0;
    for completion in completions {
        if completion.await.unwrap() {
            recorded += 1;
        }
    }

    assert_eq!(recorded, 1);
}
