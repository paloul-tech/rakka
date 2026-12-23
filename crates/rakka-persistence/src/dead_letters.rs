//! Dead letters the persistence runtimes publish about their own commands.

use rakka_core::{ActorPath, ActorSystem, DeadLetter, DeadLetterReason, Message};

/// Publishes a dead letter for one command of type `M` addressed to
/// `recipient`.
pub(crate) fn publish<M>(system: &ActorSystem, recipient: &ActorPath, reason: DeadLetterReason)
where
    M: Message,
{
    system.publish_dead_letter(DeadLetter {
        recipient: recipient.clone(),
        message_type: std::any::type_name::<M>().to_string(),
        reason,
    });
}
