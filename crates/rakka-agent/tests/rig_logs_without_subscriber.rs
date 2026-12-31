//! A call through rig does not touch an application with no `tracing`
//! subscriber (issue #364).
//!
//! `tracing` can hand its lines to the `log` crate, but only while no subscriber
//! was ever set in the process, for one call included. So the adapters turn rig's
//! lines off only where there is a subscriber. This needs a process that sets
//! none, which is why it has a file of its own.
#![cfg(feature = "rig")]

mod rig_answers;

use rakka_agent::AgentModelAdapter;
use rig_answers::*;

#[tokio::test]
async fn a_call_sets_no_subscriber_where_there_is_none() {
    for answers in every_provider() {
        adapter(answers.provider, Canned::answering(&answers.text))
            .call_with(&request(), Some(&key()))
            .await
            .expect("the answer is taken");
    }
    assert!(
        !tracing::dispatcher::has_been_set(),
        "`tracing` stops handing its lines to `log` from here on"
    );
}
