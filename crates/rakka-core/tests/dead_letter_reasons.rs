//! Dead letters an actor runtime can publish about its own messages
//! (issue #287): the reasons for a message its recipient did not handle, and
//! `ActorSystem::publish_dead_letter`.

use std::time::Duration;

use rakka_core::{ActorPath, ActorSystem, DeadLetter, DeadLetterReason};
use tokio::sync::broadcast::error::RecvError;

fn letter(reason: DeadLetterReason) -> DeadLetter {
    DeadLetter {
        recipient: ActorPath::user("dead-letter-reasons", "gate"),
        message_type: "GateCommand".to_string(),
        reason,
    }
}

#[tokio::test]
async fn a_published_dead_letter_reaches_subscribers() {
    let system = ActorSystem::new("dead-letter-reasons");
    let mut dead_letters = system.subscribe_dead_letters();

    for reason in [
        DeadLetterReason::Unhandled,
        DeadLetterReason::StashFull,
        DeadLetterReason::StashDiscarded,
    ] {
        system.publish_dead_letter(letter(reason));
        let received = tokio::time::timeout(Duration::from_secs(1), dead_letters.recv())
            .await
            .expect("dead letter should arrive")
            .expect("dead-letter channel should be open");
        assert_eq!(received, letter(reason));
    }
    system.shutdown();
}

#[tokio::test]
async fn publishing_with_no_subscriber_does_not_fail() {
    let system = ActorSystem::new("dead-letter-reasons");
    system.publish_dead_letter(letter(DeadLetterReason::Unhandled));
    system.shutdown();
}

#[test]
fn the_new_reasons_serialize_kebab_case() {
    for (reason, encoded) in [
        (DeadLetterReason::Unhandled, "\"unhandled\""),
        (DeadLetterReason::StashFull, "\"stash-full\""),
        (DeadLetterReason::StashDiscarded, "\"stash-discarded\""),
    ] {
        assert_eq!(
            serde_json::to_string(&reason).expect("reason should encode"),
            encoded
        );
        assert_eq!(
            serde_json::from_str::<DeadLetterReason>(encoded).expect("reason should decode"),
            reason
        );
    }
}

/// A subscriber that falls more than 1,024 dead letters behind misses the
/// oldest, and is told how many.
#[tokio::test]
async fn a_subscriber_too_far_behind_is_told_how_many_it_missed() {
    let system = ActorSystem::new("dead-letter-lag");
    let mut dead_letters = system.subscribe_dead_letters();
    for _ in 0..1_024 + 3 {
        system.publish_dead_letter(letter(DeadLetterReason::StashDiscarded));
    }

    assert_eq!(dead_letters.recv().await, Err(RecvError::Lagged(3)));
    for _ in 0..1_024 {
        assert_eq!(
            dead_letters.recv().await,
            Ok(letter(DeadLetterReason::StashDiscarded))
        );
    }
    system.shutdown();
}
