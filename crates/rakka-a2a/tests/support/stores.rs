//! Durable stores the surface proofs can make fail on purpose.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rakka_agent::{AgentEntityState, AgentId, AgentScope, TenantId};
use rakka_persistence::{
    DurableError, DurableStateStore, InMemoryDurableStateStore, PersistenceId, Revision,
    StateRecord, StoreFuture,
};

/// An agent store whose reads of chosen agents can be made to fail, the way
/// an agent-store outage does (issue #307). Every other call passes through,
/// so the fixture's own writes and the reads of other agents keep working.
#[derive(Clone, Default)]
pub struct ReadFailingAgents {
    inner: InMemoryDurableStateStore<AgentEntityState>,
    failing: Arc<Mutex<BTreeSet<String>>>,
    failed: Arc<AtomicUsize>,
}

impl ReadFailingAgents {
    /// An empty store whose reads all pass.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// While `on`, every load of `agent`'s entity state fails with a store
    /// error.
    pub fn fail_reads_of(&self, tenant: &TenantId, agent: &AgentId, on: bool) {
        let id = AgentScope::new(tenant.clone(), agent.clone())
            .expect("the agent scope is valid")
            .persistence_id()
            .to_string();
        let mut failing = self.failing.lock().expect("the switch is not poisoned");
        if on {
            failing.insert(id);
        } else {
            failing.remove(&id);
        }
    }

    /// How many loads this store has failed on purpose.
    pub fn failed_reads(&self) -> usize {
        self.failed.load(Ordering::SeqCst)
    }
}

impl DurableStateStore<AgentEntityState> for ReadFailingAgents {
    fn backend_name(&self) -> &'static str {
        "read-failing-agents"
    }

    fn load<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
    ) -> StoreFuture<'a, Option<StateRecord<AgentEntityState>>> {
        let failing = self
            .failing
            .lock()
            .expect("the switch is not poisoned")
            .contains(&persistence_id.to_string());
        if failing {
            self.failed.fetch_add(1, Ordering::SeqCst);
            return Box::pin(async {
                Err(DurableError::store(
                    "read-failing-agents",
                    "the agent store is unavailable",
                ))
            });
        }
        self.inner.load(persistence_id)
    }

    fn compare_and_set<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
        state: AgentEntityState,
    ) -> StoreFuture<'a, StateRecord<AgentEntityState>> {
        self.inner
            .compare_and_set(persistence_id, expected_revision, state)
    }

    fn delete<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
    ) -> StoreFuture<'a, Revision> {
        self.inner.delete(persistence_id, expected_revision)
    }

    fn persistence_ids<'a>(&'a self) -> StoreFuture<'a, Vec<PersistenceId>> {
        self.inner.persistence_ids()
    }
}
