# Agent Domain Security Validation Matrix

Status: implemented (slice 6.2).

This document maps [specification 16](plans/rakka-agent/spec.md) and the
memory clauses of [13.1](plans/rakka-agent/spec.md) to the code that enforces
them and the tests that prove it. The goal is not to claim the agent domain is
secure. It is to say precisely which security claims are *enforced*, which are
*delegated* to the deployment, and which are currently *inferred* rather than
demonstrated.

The companion documents are
[`rakka-agent-fault-injection-matrix.md`](rakka-agent-fault-injection-matrix.md),
whose closing section named this validation as still owed,
[`rakka-agent-telemetry-validation-matrix.md`](rakka-agent-telemetry-validation-matrix.md),
which does the same for the telemetry claims, and
[`rakka-v1-security-operational-defaults.md`](rakka-v1-security-operational-defaults.md),
which states the framework-versus-operator split for the substrate.

## What this slice found

Four of the five things it fixed were **fail-opens**, not missing tests: paths
where the code was wrong and no test would have noticed. Each is recorded here
with the falsification that proves the test is load-bearing — reverting the fix
and confirming the suite fails.

| Fail-open | What it was | What closed it | Falsified by |
| --- | --- | --- | --- |
| The retriever decided what a model saw | `assemble_context` re-checked every property of a retrieved record except scope, and the trait doc called that unavoidable. A backend with a wrong predicate had its bytes embedded in the immutable snapshot. | Every ranked identity is resolved through the authoritative scope-addressed store; the record *it* holds is what is checked and embedded. The retriever supplies a ranking, nothing else. | Reverting to the retriever's payload fails all 7 `memory_scope_fence` tests |
| The two guardrail chains were never compared | `AGENT_EVALUATED_GUARDRAIL_BOUNDARIES` unconditionally claimed memory-ingress was evaluated, so a mandatory ingress-only stage satisfied coverage at an authority that had never seen a retrieval bundle. | The deployment attests with `AgentToolAuthority::with_memory_ingress`, and the attestation is checked against a chain *declaration digest*. Unattested, the authority does not count the boundary and fails closed. | `an_empty_bundle_chain_at_the_same_revision_is_refused_at_wiring` — the case a revision comparison misses |
| The attested chain was not the installed one | The attestation took a bare `AgentMemoryRetrieval`, compared digests and dropped the reference. Nothing bound it to the bundle the run assembles through, so a bundle attested and then not installed satisfied the check and ran no ingress stage — which is the shape the positive control itself had. | `with_memory_ingress` takes the `AgentRunMemory`, so the object attested is the object the run assembles through; a memory carrying no bundle is refused, and `AgentToolAuthority::attests` re-checks a memory assembled elsewhere. | `the_attested_memory_is_the_one_the_run_assembles_through` — dropping the run's memory leaves its ingress stage uncounted |
| A resolver's words became durable state | `AgentCredentialError`'s `Display` reached `record_attempt_failure`, which writes into the workflow outbox row and the fleet index — both unbounded, both durable, both fleet-readable. | The attempt persists Rakka-authored text naming the logical binding; the resolver's own detail goes to a bounded `tracing::warn!` and nowhere else. Every persisted attempt detail is truncated at `AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH`. | Reverting shows the sentinel in the fleet entry's `last_error_code` |
| A general worker killed sandboxed work | One fleet, any worker claims any ticket, and a worker whose router rejects the class refuses *definitively*. In a heterogeneous fleet the race decided, and the wrong winner failed the effect permanently. | `AgentDispatchClaimFilter` skips a non-served entry **before taking the lease**, so the ticket stays claimable. Counted as `class_filtered`, which needs no durable write. | Reverting fails the 3 routing tests in `executor_isolation` |

The fifth was softer: retention had no production caller anywhere, so
`purge_run` was a capability nobody composed. It now has
`discharge_run_memory_retention` and `AgentMemoryRetentionSweep`, and a
`terminal_at` stamp to measure from — `updated_at` could not serve, because a
terminal run keeps accepting settlement commands and the deadline would recede.

### The pre-upgrade backlog, and the one-time repair

The stamp is written at the single terminal transition, under the
already-terminal guard that makes it once-only. That guard also puts an entire
population out of reach: **a run that was already terminal when the field
shipped never re-enters the one place that could stamp it.** Nothing in normal
operation can, so `discharge_run_memory_retention` answers
`TerminalTimeUnknown` for that run *for the life of the deployment*, and its
session rows and context snapshots — the tier that embeds model-visible
content — are never purged. The only signal was `terminal_time_unknown`, a
counter climbing beside a healthy `discharged`, with no documented remediation.
Refusing silently forever is the one option that leaves content past its
window, so it is not the option taken.

`backfill_run_terminal_stamp` repairs one scope and
`AgentRunTerminalStampBackfill` is the bounded, deployment-invoked pass over
many — the same shape as the retention sweep, and for the same reason: Rakka
keeps no index of runs by terminal state, so enumeration belongs to the
application. Four properties are what make it safe to run against a live
fleet, and each is asserted:

- **The clock is `updated_at`, and it is sound in one direction only.** It is
  the time of the last accepted transition, so for a terminal run it is never
  *earlier* than the true terminal time: the terminal transition sets both to
  the same instant, and only transitions landing afterwards move it on. A
  backfilled deadline therefore falls at or after the real one — the run is
  retained at least as long as policy requires and never purged early. That
  asymmetry is the argument for repairing at all: erring late is recoverable by
  running the sweep again, erring early destroys a record no replay can
  rebuild. It is an approximation, and it is written down rather than implied.
- **It is opt-in, not something the discharge does on its own.** Re-dating a
  retention clock is a decision a deployment makes; a sweep that did it
  silently would turn "this run's window has elapsed" into "this run's window
  elapsed relative to whenever the migration happened to run", with nothing in
  the record saying so.
- **It never moves a stamp that exists.** The guard is re-checked inside
  `AgentRunState::backfill_terminal_at`, not trusted from the caller, so a
  completed migration is safe to re-drive and a normally-stamped run is
  untouched. `updated_at` itself is deliberately not moved either — a repair is
  not an accepted transition, and moving it would push the clock the next pass
  would read.
- **It loses every race.** The write is a compare-and-set against the revision
  it read, so a resident entity that wrote in between wins and the pass reports
  `Conflicted` — the only retryable outcome — rather than clobbering it. In the
  other direction the entity's own persist drops its cached record on a
  revision conflict and recovers the authoritative one, so a backfill racing a
  live terminal run costs that run one re-driven command, not a wedge.

**Operational ordering: run it once the fleet is fully upgraded, never during
the rolling update.** A repaired record carries run-state schema version 2,
which a binary from before the bump fails closed on — correctly, since that
binary would otherwise load it and drop the stamp again on the next settlement
it applied. Repairing early therefore makes those records unreadable to peers
still running, and nothing is gained by hurrying: an unstamped record is
refused by the discharge, not deleted. A migration is complete when a pass over
the same scopes reports `conflicted: 0` and `stamped: 0`.

Proven in `tests/memory_retention.rs` (8 clauses), each falsified: removing
both once-only guards, dropping the schema upgrade, taking the stamp from
`accepted_at` instead of `updated_at`, propagating a revision conflict as an
error, and reporting a stamp without writing one each fail their own test.
Removing only the *caller's* guard does not — which is the point of re-checking
inside the mutator, and is what that arrangement was verified for.

## Specification 16, clause by clause

| Clause | Enforced where | Proof | Status |
| --- | --- | --- | --- |
| Every request authenticated and tenant-authorized before data access | `A2AAuthorizer` hook per operation class; tenant is a *key* on every scoped read | `rakka-a2a` surface tests | **Authn delegated** — see "Delegated to the deployment" |
| Policy checks before existence-revealing queries | `query.rs` goal-view owner wrapper; `runsync.rs`/`error.rs` map denial to not-found | `goal_view.rs`, `coordination_surface.rs` | Met |
| Tool capabilities declared outside model output, enforced before scheduling and dispatch | `AgentToolRegistry` + `AgentToolAuthority` | `tool_authority.rs` | Met |
| Descriptor ≠ dispatch authority; five layers each validated at its boundary | `tools.rs` authorize ladder | `tool_authority.rs`, `model_provider_dispatch.rs::a_revoked_tool_is_withheld_from_the_model_visible_list`, `tools::tests::a_model_grant_records_the_profile_record_and_the_visible_tools` | **Met, 5 of 5** — the model-visible descriptor rung is wired since Phase 7 slice 7.1: the authority computes `model_visible(envelope, settings)` onto the grant and the Rig adapter declares exactly that list |
| A dispatcher lacks ambient authority beyond its declared trust/tool/tenant class | Claim-time `AgentDispatchClaimFilter` + the authority's `execution-policy-unroutable` gate, as two independent layers | `executor_isolation.rs` | Met for routing; the worker's *actual* isolation is the platform's |
| Versioned ordered guardrail stages at all seven boundaries | `AgentGuardrailChain`, evaluated at model-request, tool-request, tool-response, model-response, memory-ingress, A2A ingress, and A2A egress. The two response points (`AgentToolAuthority::review_tool_response`, `review_model_response`) run in the dispatcher after the call and before the outcome exists — the last point at which the result is only in memory — so a blocked result or turn reaches neither the run, its session memory, nor a later context snapshot; each fails the effect as a determinate `guardrail-blocked` outcome of a call that did run, delivered once and never retried, and a transformed result or turn is what is delivered. A2A ingress runs at the agents surface's authorized leaves once per request; A2A egress runs in the two in-process send executors before the surface sees the message. The memory and A2A chains are attested on the authority (`with_memory_ingress`, `with_a2a_guardrails`) against a declaration digest, and count toward coverage only once attested | `tool_authority.rs`, `model_response_guardrails.rs` (`a_blocked_model_response_ends_the_run_once_and_never_reaches_memory`, `a_transformed_model_response_is_what_the_run_records`, `a_checkpoint_requiring_model_response_stage_fails_closed`, `a_model_response_only_mandatory_stage_satisfies_coverage`), `memory_ingress_guardrails.rs`, `memory_guardrail_chain_consistency.rs`, `rakka-a2a/tests/ingress_egress_guardrails.rs` (`an_ingress_block_refuses_the_send_and_creates_nothing`, `an_ingress_transform_is_what_the_task_records`, `an_ingress_block_reaches_an_in_process_executor_as_a_refused_finding`, `an_egress_block_refuses_the_delegation_send_before_the_service_sees_it`, `an_egress_transform_is_what_the_service_receives`) | **Met, 7 of 7** |
| Bounded outcome set, stable reason code, protected evidence | `AgentGuardrailOutcome` | `guardrails.rs` unit tests | Met |
| A failure's deciding identity is a bounded code and a stage id, never text | `AgentFailureReason`, bounded on construction and on decode; it carries a code and a stage id only, so a refusal's message and a collaborator's detail reach no record through it | `failure_reason_records.rs`, `secret_exclusion.rs::an_exhausted_resolution_records_the_resolvers_code_and_never_its_detail`, `model_response_guardrails.rs::a_built_in_stage_is_named_on_the_runs_records_and_its_message_is_not` | Met |
| Deployment/tenant policy adds mandatory guardrails a definition cannot weaken | Deployment chain `mandatory()`; envelope `mandatory_guardrails` | `tool_authority.rs`, `definition_setup_envelope.rs` | Deployment-level met; **tenant-level does not exist** |
| A transform is deterministic under a recorded revision; a retry reuses the accepted input | Synchronous rule trait + per-stage revision + the intent's chain-revision pin | `tool_authority.rs` | Met |
| `report-only` grants nothing | Structural: the fold cannot set a disposition from it | `guardrails.rs`, `memory_ingress_guardrails.rs` | Met |
| Immediate revocation re-checked before external invocation | `AgentEntityAuthority::authorize` re-loads durable state per attempt | `wait_invalidation.rs` (12 tests), `tool_authority.rs` | Met, **not atomic** with the invocation (below) |
| Credentials resolved only for the bounded attempt, never logged or persisted | Resolution between durable `Started` and `invoke`, dropped after; `AgentEphemeralCredential` has no `Serialize` and a redacting `Debug` | `secret_exclusion.rs` (14 tests), incl. a kill *while the credential is live* | Met |
| Memory retrieval enforces tenant, agent, classification before ranking | `MemoryRetrievalQuery::admits` as pre-ranking predicates, and — new — the authoritative store resolves every ranked identity | `memory_scope_fence.rs`, `private_memory_retrieval.rs` | Met; *purpose* restrictions remain unmodelled |
| Communal memory treated as an injection source; provenance and trust available to the context builder | Every claim on its way into a snapshot is resolved through the authoritative store, re-checked, and evaluated at the memory-ingress boundary on its statement, with its id and space in the context. A blocked claim, a claim a stage would checkpoint, and a transform that changes what a claim points at are dropped. The snapshot carries each claim's trust state and provenance beside its statement. The communal bundle's chain is attested with the private one | `communal_claim_retrieval.rs` (29 tests), `memory_guardrail_chain_consistency.rs`, `communal_snapshot_record.rs` | Met for the boundary; **what a stage decides is the deployment's**. A claim is evaluated as its statement object, not as bare content, so a stage written for private memory allows every claim until it branches on `context.claim` (see "Delegated to the deployment"). Rendering the claims as untrusted data in a prompt is the application's model adapter's |
| A communal claim is read only by a run granted its space and holding its required read capabilities, checked before ranking and again on the record | `CommunalRetrievalQuery::admits` on the authoritative record; the retriever is never called for a space outside the effective grant; the grant is the definition's, narrowed by setup and by the run's delegation envelope, which the run entity hands to assembly. A read capability authorizes no tool dispatch | `communal_claim_retrieval.rs`, `communal_read_grant.rs`, `communal_run_grant.rs` (the run entity's own envelope reaches assembly), `handoff_record.rs` (a handoff's target holds only what the catalog states, for a task with no envelope of its own as for an enveloped one: `a_plain_tasks_handoff_grants_only_what_the_catalog_states`, `a_task_that_only_names_a_goal_is_narrowed_like_a_plain_task`, `the_target_of_a_plain_tasks_handoff_appends_only_inside_the_catalogs_spaces`; a refused handoff gives no envelope: `task.rs::handoff_envelope_tests`), `tool_authority.rs` (`a_read_capability_authorizes_no_tool_dispatch`), the graph's `keyword_search` conformance clause, and `communal_read_path.rs` in `examples/multi-agent-goal-acceptance` with real entities | Met. Until issue #142 a handoff of a task that carried no delegation envelope was not narrowed by the catalog. *Purpose* restrictions remain unmodelled |
| Only reviewed claims reach a model context by default | `CommunalRetrievalPolicy::verified_only` is the default; `Retracted` is refused whatever a policy says | `communal_claim_retrieval.rs` (`a_record_the_query_no_longer_admits_is_rejected`), `communal.rs` unit tests | Met; admitting `Proposed` is a deployment's explicit choice |
| A communal search by meaning applies every restriction before ranking, and never compares vectors of two embedding models (issue #140) | The store admits, then ranks: a candidate is a live claim the search admits whose stored embedding has exactly the query's model, dimension count and pipeline version. On PostgreSQL every filter is a predicate of the one statement, before its ordering, and every row it returns is decoded and re-checked against its own record; a row the record does not admit is refused as drift. Context assembly still resolves and re-checks every ranked identity | The graph's `semantic_search` conformance clause (in memory, and on PostgreSQL with pgvector), `postgres_semantic_search_proofs.rs` (`postgres_a_drifted_filter_column_cannot_leak_a_claim_when_dsn_is_set`), the graph's `communal_retrieval.rs`, and `communal_semantic_read_path.rs` in `examples/multi-agent-goal-acceptance` with real entities | Met. The scan is exact; no approximate index is involved |
| A claim's embedding never outlives the claim's content (issue #140) | A tombstone and a delete remove the embedding in the operation that withdraws the content, and no embedding is stored for a tombstoned claim. On PostgreSQL the embedding write changes only a row that is not tombstoned, and a table trigger clears the embedding of any tombstoned row, whichever binary wrote the tombstone | The conformance clause; the graph's `erasure_drops_the_embedding_itself`; `postgres_an_earlier_tombstone_clears_the_embedding_when_dsn_is_set`, `postgres_a_tombstone_beats_a_late_embedding_when_dsn_is_set` | Met for the store. **A copy the embedder kept is outside it** (see "Erasing a claim does not reach the copies outside the graph") |
| A claim's text reaches an embedder only when the deployment stated its classification (issue #140) | The append executor and the embedding pass take the set of classifications they may send, with no default. `Redacted` is refused whatever the set says, and a `Retracted` or tombstoned claim is not sent. The pass lists by the claim's record, not by an index column | The graph's `claim_append_executor.rs` (`the_executor_sends_only_the_classifications_it_was_given`), `claim_embedding_pass.rs` (`the_pass_sends_only_what_its_set_allows`), and the drifted-column proof above | Met for claims. **The query is not classified**: see "Delegated to the deployment" |
| A failed embedding never fails a claim append (issue #140) | The executor embeds after the store answered the append and drops every failure of that step | `claim_append_executor.rs` (`a_failed_embedding_does_not_fail_the_append`) | Met. Nothing counts such a failure; it shows as a claim owed an embedding |
| Tool arguments, prompts, raw memory, credentials, high-cardinality ids never metric labels | `validate_agent_domain_metric_attributes` per observation | `agent_metrics.rs`, and `secret_exclusion.rs` over the whole emitted *series set* | Met |

## MCP client, specification 16 (Phase 7 slice 7.7)

| Clause | Enforced where | Proof | Status |
| --- | --- | --- | --- |
| MCP egress is a required policy hook: no client exists before `McpEgressCheck` passes; `McpAllowAllEgress` is the only opt-out | `client::connect`/`sync_mcp_descriptors` run the check before a transport or credential exists, for a publish-time sync and a dispatch attempt alike. The check judges the configured URL only: the injected client must be built with no proxy and no redirects (`testkit::hardened_reqwest_client`), since reqwest reads environment proxies whatever its features and a `307`/`308` would carry an API-key header to a host the check never saw | `crates/rakka-agent-mcp/tests/client_dispatch.rs::an_egress_refusal_fails_before_any_client_exists_and_never_touches_the_credential`, `crates/rakka-agent-mcp/tests/client_dispatch.rs::the_hardened_client_follows_no_redirect_so_a_307_cannot_carry_the_key_past_the_check`, `crates/rakka-agent-mcp/tests/descriptor_sync.rs::a_refusing_egress_rule_stops_the_sync_before_any_request_is_made`, `crates/rakka-agent/tests/mcp_client_dispatch.rs` scenario 3 (`an_egress_refusal_fails_the_attempt_under_the_deployments_code_after_the_credential_was_resolved_and_dropped`) | Met, for a client built as documented |
| No child process without a deployment launcher; a launch the deadline cancels leaves no process behind | `McpDispatchToolExecutor::new` refuses a `ChildProcess` binding (`mcp-transport-unsupported`); only `with_launcher`, which takes the launcher together with the bindings, admits one | `crates/rakka-agent-mcp/tests/child_process.rs::a_child_process_binding_is_refused_without_a_launcher`, `crates/rakka-agent-mcp/tests/child_process.rs::an_elapsed_deadline_mid_launch_cancels_the_launch_future`, the gated `crates/rakka-agent-mcp/tests/child_process_launcher.rs::a_child_that_never_reads_its_input_is_killed_when_the_transport_drops` | Met |
| MCP credentials only through the resolver, only for the attempt, never durable | The dispatcher resolves the effect's `credential_binding` — the tool's, or the server-level one the sync copied into it — inside the attempt and hands it to the executor, which sets the declared header and drops it after; an HTTP attempt whose binding names a credential that did not arrive is refused `mcp-credential-missing` before any client exists; server-chosen text the attempt keeps (the `isError` detail, the result, a refusal's reported name) has the credential's material replaced by `<redacted>`; a publish-time sync whose server-chosen text carries the credential it sent stores nothing (`mcp-descriptor-credential-echoed`); no Rakka path logs, serializes, or persists it (rmcp logs too: a page or any other answer that is not MCP is taken out before rmcp sees it, and what rmcp still logs, an MCP error that repeats the credential at `DEBUG` and `TRACE` included, is outside that claim and listed in `rakka-agent-observability-catalogue.md`) | `crates/rakka-agent/tests/mcp_client_dispatch.rs` scenarios 1–2 (`an_mcp_tool_call_dispatches_through_the_router_with_the_resolved_credential`, `the_credential_never_reaches_a_durable_record_or_the_fleet_index`), scenario 5 (`the_secret_exclusion_scan_covers_the_mcp_types`), scenario 6 (`a_server_level_credential_binding_alone_reaches_the_wire_through_the_dispatcher`), scenario 7 (`a_credential_the_server_echoes_into_its_error_text_is_redacted_before_it_is_persisted`), and `crates/rakka-agent-mcp/tests/client_dispatch.rs::an_http_binding_that_names_a_credential_fails_closed_without_one`, `::server_chosen_text_is_scrubbed_of_the_attempts_credential`, and `crates/rakka-agent-mcp/tests/sync_credential_echo.rs` (seven tests) | Met |
| MCP is never an agent-to-agent channel (specification 14.4) | The server's reported `serverInfo.name` — from the `initialize` result, or from a `server/discover` result's `_meta` — is checked against `MCP_PEER_AGENT_SERVER_PREFIX` at sync and at dispatch alike; a match refuses `mcp-peer-agent-channel-refused`. A server that reports no `serverInfo` passes: the rule holds against a Rakka agent that identifies itself (a cooperative threat model), not one that hides | `crates/rakka-agent-mcp/tests/descriptor_sync.rs::a_server_that_identifies_as_a_rakka_agent_is_refused`, `crates/rakka-agent-mcp/tests/client_dispatch.rs::a_server_that_identifies_as_a_rakka_agent_is_refused_at_dispatch_as_well` | Met, for a self-identifying server |
| Recovery never executes against a materially different schema (11.8) | The executor's dispatch-time recheck compares the live `tools/list` entry's schema digest against the descriptor's own, cached under an executor-chosen TTL (default 60 000 ms; `0` rechecks every attempt); a listing that has not ended after 64 pages is refused, not cached | `crates/rakka-agent-mcp/tests/client_dispatch.rs::the_recheck_is_cached_under_the_ttl_and_refuses_a_changed_schema`, `::a_listing_that_never_ends_is_refused_at_the_page_cap_by_the_sync_and_the_recheck` | Met within the recheck TTL, for MCP tools: a server that reshapes a tool inside the TTL is called under the cached listing until it expires |
| A stored MCP result is written through a sink handed the run that produced it, and recorded only behind a reference the default policy accepts | `McpArtifactSink::put_result` is handed the run scope; the executor validates the returned reference (`validate_artifact_ref`) before it becomes the run's record, and a refused one fails the attempt `invalid-artifact-reference` | `crates/rakka-agent-mcp/tests/artifact_sink.rs` | Met. Filing the artifact under that run is the sink's contract; an `McpArtifactStore` converted into a sink drops the scope, because `put_artifact` has nowhere to take it |
| A publish-time sync is bounded in time and leaves no session open | `sync_mcp_descriptors` and `sync_mcp_descriptors_over` apply `MCP_SYNC_TIMEOUT_DEFAULT_MS` over the handshake and the listing, and their `_within` twins the caller's bound; a session the sync opened is closed on every path, before the answer is judged, under its own fixed close bound | `crates/rakka-agent-mcp/tests/sync_deadline.rs` | Met for the bound. The close is structural: no test counts a server-side close |

## Memory: specification 13.1

| Clause | Session | Snapshots | Private | Communal graph |
| --- | --- | --- | --- | --- |
| Explicit tenant and ownership scope | Key | Key (record's own `scope` field) | Key | Key |
| Authorize before revealing existence | Wrong scope ≡ absent | Wrong scope ≡ absent | Wrong scope ≡ absent, byte-identical | `authorization_isolation` conformance clause |
| Stable idempotent operation ids | Yes | First-writer-wins | Operation ledger | Yes |
| Provenance and classification preserved | Yes | Yes | Yes | Yes |
| Retention, tombstone, deletion | `purge_run`, now with a caller and a conformance clause | `purge_run`, purged first | Retention, tombstone, delete, `purge_expired` | `tombstone`, `delete`, and a per-space retention sweep with a window per trust status. Fourteen conformance clauses, listed under "One contract, every backend" |
| Resolved credentials excluded | `secret_exclusion.rs` | same | same | Not swept |
| Authoritative records distinguished from derived indexes | n/a | n/a | The store answers; the index only ranks | The store answers; a ranking only names identities, and on PostgreSQL a search-index row its record does not admit is refused as drift |

## Delegated to the deployment, and named here so it is not assumed

- **Authentication.** `rakka-a2a` performs none. `AllowAllAuthorizer` is the
  default wired at `handler.rs`, and the crate's routers add no auth layer. A
  deployment that mounts the surface without an authorizer has an open surface.
- **The request-supplied tenant.** `A2AHeaderTenantResolver` accepts
  `request.tenant` when no `x-rakka-tenant`/`x-tenant-id` header is present,
  and `default_tenant` assigns one when nothing resolves. Both are documented
  as appropriate only behind an ingress that authenticates and sets the header.
  Behind a misconfigured ingress they are a tenant-spoofing door.
- **What an execution class actually isolates.** Rakka routes by the class and
  refuses to run an effect on a worker that does not serve it. The worker pool,
  Kubernetes RBAC, NetworkPolicy, credential issuer, and sandbox behind the
  reference are the platform's.
- **What an executor puts in its error text.** Rakka bounds it and persists it;
  it cannot know what is secret inside it. The contract is stated on all nine
  executor traits and on the credential resolver.
- **What a memory-ingress stage does with a communal claim.** Rakka evaluates
  every claim at the boundary and requires the communal bundle to carry the
  dispatch authority's chain. It hands a stage the claim's statement object,
  with the text under `object.value.inline`, where a private memory is handed
  its bare content. A stage that was written for private memory and inspects
  a top-level string therefore allows every claim. The stage must branch on
  `AgentGuardrailContext::claim` before the bundle is wired. A deployment can
  see what its own chain does with a claim:
  `rakka_agent::testkit::evaluate_claim_at_memory_ingress` evaluates one
  through the boundary step assembly runs and answers what that step does
  with it: pass it on as it is, pass on a transform of it, or drop it.
  `CommunalClaimFixture` builds a claim that carries text the chain should
  catch (issue #144). The clause covers that step only, not the admission
  checks before it or the byte budget after it, and shows what a chain does
  with the claims a test hands it and no others. It attests nothing. Rakka does not know whether a deployment ran it, and
  nothing in Rakka checks that a stage reads a claim's shape.

- **What an embedder receives, and what it keeps.** A deployment that ranks
  communal claims by meaning (issue #140) wires an embedder, and the embedder
  may be a service outside the deployment. It is sent the text of each claim
  whose classification the deployment stated, and the query of every turn
  that searches: up to 1,024 bytes derived from the run's recent session
  entries. **The query carries no classification and is not filtered.** A
  deployment whose session text must not leave it must not wire an external
  embedder into the retriever. Rakka resolves no credential for an embedder
  and persists none; the embedder's transport, its credential and its own
  retention are the deployment's. Rakka bounds what an embedder's failure can
  do (it is dropped at append and in the pass, and degrades one space's
  search), and cannot know what is in its error text.

## Owed, and why

- **Communal search by meaning has limits a deployment will meet.** It is an
  exact scan with no approximate index, it has no relevance floor, the
  snapshot does not record the embedding model, no metric counts embeddings
  that failed at append, and nothing bounds an embedder call in time (issue
  #140). They are listed in `rakka-agents.md`, "Search by meaning is opt-in".
- **The communal search index spans tenants.** On PostgreSQL the word index is
  one index over the claim table. Every statement carries its tenant and space
  and returns only that scope's rows, so nothing is disclosed, but the work a
  search does for a common word grows with how many claims of every tenant
  hold it. A deployment that needs the cost isolated per tenant runs a
  database per tenant.
- **A claim a run has read stays in that run's snapshots.** See "Erasing a
  claim does not reach the copies outside the graph" below.
- **A cancelled graph migration keeps its lock.** `migrate` on the PostgreSQL
  graph store holds a session-level advisory lock, and a cancelled or
  timed-out call leaves it held on that connection until the connection
  closes. What is owed is removing that leak, which needs `migrate` to own a
  connection and so changes its signature. The wait is no longer unbounded
  (issue #143): another migrator stops after the store's lock wait, five
  minutes unless `with_migration_lock_wait` set another, and its refusal
  names the holder's backend process id, its connection age and its state,
  or says what of that it could not read. A
  waiter cannot tell a leaked lock from a first migration still building its
  indexes, so a node that starts during a longer first migration is refused
  too, and succeeds on a retry.
- **No durable mark of a degraded communal search.** A space whose search
  failed is listed among the spaces searched, and a grant that could not be
  read leaves an ordinary version 1 snapshot. "Searched and found nothing" and
  "the search failed" differ only on a counter that carries no run label. The
  private tier has the same gap.
- **Descriptor/endpoint revision pinning across recovery.** Generic tool
  intents record no descriptor digest; the workflow tool records one that
  nothing compares.
- **Tenant-scoped mandatory guardrails.** Deployment-level exists; nothing keys
  a mandatory set to a `TenantId`.
- **The revocation re-check is not atomic with the invocation.** Two durable
  writes and a credential resolution sit between `authorize` and `invoke`. A
  revocation landing in that window is honoured on the next attempt, not this
  one.
- **A cardinality oracle in `SessionPurgeOutcome::Purged { entries }`.** A
  nonexistent scope answers zero and a populated one does not. Deliberately not
  collapsed: the count is what makes a fleet sweep observable and a purge
  auditable, and no memory surface is reachable from A2A or the operational
  query. Any surface that ever exposes purge to a caller MUST authorize the
  scope first and SHOULD collapse the count.
- **Erasing a claim does not reach the copies outside the graph.** A `delete`
  or `tombstone` on the communal graph removes the claim's content from the
  graph's own rows and from its replay ledger, and from nothing else. What
  still holds the content afterwards:
  - **The run record.** The `ClaimAppend` effect request on the run that asked
    for the append keeps the subject, predicate, object, and evidence
    references. Rakka does not purge run records.
  - **Session memory.** A tool result the claim was mapped from stays in the
    run's session memory until that run's retention is discharged.
  - **Evidence artifacts.** The store holds references only; the artifacts are
    the application's.
  - **Transition reasons, after a tombstone.** A tombstone keeps the whole
    transition history, free-text reasons included. A reason that quotes the
    statement survives a tombstone and is removed only by a delete.
    `postgres_delete_leaves_no_statement_bytes_when_dsn_is_set` shows both
    halves.
  - **Context snapshots.** A run wired with the communal read path (issue
    #69) embeds the claims a turn selected in that turn's snapshot: statement,
    provenance, and evidence references. The snapshot is immutable and keeps
    its copy until the run's snapshot purge; a claim erased afterwards cannot
    enter a later snapshot. The rule below for private memory applies
    unchanged, and Rakka keeps no index from a claim to the snapshots that
    hold it.
  - **An embedder.** A deployment that ranks claims by meaning (issue #140)
    sent the claim's text to its embedder when the claim was appended or
    when the pass reached it. The stored embedding is erased with the claim;
    whatever the embedder's own service kept is the deployment's.
  - **The database's own physical copies.** The no-bytes proofs are logical:
    they read every row a query can reach. PostgreSQL keeps the superseded row
    versions, in the table, its out-of-line storage, and its indexes, until
    vacuum reclaims them, and write-ahead-log archives, base backups, and
    replicas hold them for as long as the deployment keeps those. Backup
    retention and vacuum policy are the deployment's.

  What erasure does reach, beyond the claim's own rows and its replay ledger,
  is the PostgreSQL search index: a tombstone clears the claim's search words
  in its one statement, a delete removes the row, and a table trigger clears
  the words of any tombstoned row, whichever binary wrote the tombstone
  (`postgres_tombstone_clears_the_search_words_when_dsn_is_set`,
  `postgres_an_earlier_tombstone_statement_clears_the_search_words_when_dsn_is_set`,
  `postgres_delete_leaves_no_row_when_dsn_is_set`).

  Erasing a subject's content therefore means deleting the claims and also
  discharging the retention of the runs that produced them and of the runs
  that read them. Rakka keeps no
  reverse index from a claim to the run records that copied it, for the reason
  the next item gives. The tombstone also keeps the statement's fingerprint,
  and a gated promotion in the stub's history keeps the gate's own digest of
  the statement. Neither is salted, and the fingerprint is the same in every
  space: someone who already knows a statement, or can enumerate a small set
  of candidates, can confirm it against the stub. A caller who cannot accept
  that uses `delete`.
- **Cross-tier erasure.** A private `delete` does not discharge an erasure
  request on its own: the snapshots of every run that embedded the memory must
  also be purged. Required by scenario 17's retry determinism — a store that
  scrubbed embedded content would make the immutable tier mutable — and bounded
  by the retention window, 30 days by default. Both the exposure and its bound
  are proven in `memory_retention.rs` rather than left as a footnote.
- **The generic workflow outbox still persists an unbounded failure
  message.** The 512-byte bound this slice put on every persisted attempt
  detail lives in the agent substrate
  (`rakka_agent_workflow::AGENT_DISPATCH_LAST_ERROR_MAX_LENGTH`, which
  `AGENT_DISPATCH_FAILURE_DETAIL_MAX_LENGTH` aliases) and covers the fleet
  index and every agent-domain outbox row. `rakka-workflow`'s own
  `record_outbox_failure`, reached by `dispatch_due_outbox` on the non-agent
  path, still stores the application's message as `last_error` unchanged.
  Left deliberately: that path is a v1 compatibility surface shared by every
  workflow consumer, and bounding it is a substrate decision with its own
  compatibility note, not an agent-domain fix. Until it is taken, a non-agent
  workflow's outbox row carries whatever its dispatcher chose to say.

## One contract, every backend

The three memory stores and the vector retriever now share one suite —
`rakka_agent::memory_conformance` — instead of two hand-written copies that
drift. The isolation clauses compare a foreign scope's answer to a *third
genuinely-empty* scope's by **whole value**: `is_empty()` and `is_none()`,
which the previous copies used, are satisfied by a backend that answers
"empty" differently from how it answers an unknown scope, and that difference
is the disclosure. Two clauses did not honour that rule and now do: the
withdrawal arm aimed at an id that exists in no scope, which proved a
not-found path exists and nothing about isolation, and the retriever clause
compared answers by length. The withdrawal arm now targets a primary-owned
record no outsider twins — comparing the outsider's refusal to an uninvolved
scope's refusal for the *same* id, since `MemoryError::NotFound` echoes the id
asked for and two different ids could never compare equal — and re-reads the
record to prove it survives un-withdrawn. The retriever clause compares whole
outcomes, and asserts the empty scope's own answer is empty, without which a
retriever ignoring scope altogether would answer the primary's corpus to every
scope, empty included, and match itself. Exhaustiveness is a compiler matter —
one operation enum per trait, matched with no wildcard — so a method added to
a trait fails to build until its isolation arm exists.

| Clause | What a non-conformant backend does | Runners |
| --- | --- | --- |
| Session, snapshot, and private scope isolation | Answers an outsider differently from an empty scope | in-memory (ungated), PostgreSQL (DSN-gated) |
| Snapshot isolation specifically | Keys on the reference rather than the record's own `scope` field — `persist` takes no scope argument, so that field is the whole fence | same |
| Private write preconditions | Lets a stale expectation overwrite a concurrent write | same |
| Tombstone and delete erasure | Lets a replayed pre-withdrawal write resurrect withdrawn content | same |
| Retention purge | Ignores a legal hold, or purges before the window elapses | same |
| Filters before ranking | Answers a *short* page, because it filtered after its `LIMIT` | in-memory, pgvector |
| Ranked record matches the authoritative one | Returns a stale or synthesized copy | same |

The pgvector arm needs the `vector` extension, which a stock `postgres` image
does not carry. Without it the arm **announces** the three clauses it did not
run rather than reporting a silent `ok`, and
`RAKKA_POSTGRES_PGVECTOR_REQUIRED=1` turns that announcement into a failure —
what a CI or release run should set, since a suite that quietly stops covering
what its name claims is the failure mode this whole document exists to refuse.

Verified against PostgreSQL 16 with pgvector 0.8.5: all thirteen clauses pass
under `RAKKA_POSTGRES_PGVECTOR_REQUIRED=1` with no skips, so the shared suite
holds on both backends unchanged — the acceptance shape slice 2.4 established
for the knowledge graph.

The communal graph holds the same two erasure rows under its own suite,
`rakka_agent_knowledge_graph::conformance`, which the in-memory store, a test
backend with tighter declared limits, and PostgreSQL all run unchanged
(issue #68):

| Clause | What a non-conformant backend does | Proven by |
| --- | --- | --- |
| Tombstone withdraws content | Keeps the statement, evidence, or embedding on the stub, or drops the provenance or the transition history | `tombstone_withdraws_content` |
| A stub is hidden from discovery | Lists a stub in a default query, lets a subject, predicate, or object filter match one, or follows a tombstoned edge | `tombstoned_claims_are_hidden_from_discovery` |
| A stub is frozen | Lets a stub's trust status move, tombstones it twice, or appends one | `a_stub_is_frozen` |
| Tombstone and delete erasure | Lets a replayed append or transition return or restore withdrawn content | `tombstone_replay_and_erased_operations`, `a_deleted_claim_cannot_be_restored_by_replay` |
| Delete erases | Leaves the claim, a transition, or a listing of it behind | `delete_erases_a_claim` |
| Stale delete | Deletes a claim whose transition count or tombstone state differs from what the caller read, or spends the operation id on the refusal | `a_stale_delete_changes_nothing` |
| Erasure isolation | Answers a foreign-scope tombstone or delete differently from an absent claim, or acts on it | `tombstone_isolation`, `delete_isolation` |
| Operation kinds | Lets one operation id serve two kinds of operation | `erasure_operation_kinds` |
| One operation id, one claim | Answers a delete's or tombstone's id, replayed for a different claim, as a success that erased nothing | `an_erasure_operation_id_belongs_to_one_claim` |
| Retention purge | Ignores a legal hold, purges before the window elapses, ages a claim from its creation instead of its last transition, or judges a stub by its trust status | `retention_ages_claims_by_trust_status` |
| Retention is bounded | Examines more than its batch, or skips or repeats a claim across a cursor | `retention_is_bounded_and_resumable` |
| Retention leaves a claim that moved | Deletes a claim whose trust moved, or that was tombstoned, between the sweep's read and its delete | `retention_leaves_a_claim_that_moved` |
| Retention leaves a claim that moves between its two reads | Ages a claim by a transition that is no longer its last, sends a delete for a claim it has seen move, or counts a claim that was retracted, deleted or promoted under it as damaged (issue #137) | `retention_leaves_a_claim_that_moves_between_its_two_reads` |

What only a live database can prove is in
`crates/rakka-agent-knowledge-graph-postgres/tests/postgres_erasure_proofs.rs`.
It runs the append and transition statements of the build before this change,
frozen byte for byte, against the current schema:

| Property | Proven by |
| --- | --- |
| The earlier schema migrates in place with its rows, and a second migration rewrites nothing | `postgres_migrates_the_earlier_schema_with_rows_when_dsn_is_set` |
| An earlier binary still appends and transitions after the migration | `postgres_an_earlier_binary_still_appends_after_the_migration_when_dsn_is_set` |
| No statement bytes remain in any row after a tombstone, or after a delete | `postgres_tombstone_leaves_no_statement_bytes_when_dsn_is_set`, `postgres_delete_leaves_no_statement_bytes_when_dsn_is_set` |
| An earlier binary's in-flight transition cannot write a statement back over a stub, or over a deleted claim | `postgres_an_earlier_transition_statement_cannot_write_over_a_stub_when_dsn_is_set`, `postgres_an_earlier_transition_statement_against_a_deleted_claim_applies_nothing_when_dsn_is_set` |
| An earlier binary's replayed append cannot restore a deleted claim | `postgres_an_earlier_binary_replaying_an_erased_append_cannot_restore_it_when_dsn_is_set` |
| A tombstone or delete racing a transition ends as if the two had run one after the other, in the order they reached the claim's row; both orders are forced on every run | `postgres_a_tombstone_and_a_transition_queued_on_one_claim_end_as_they_queued_when_dsn_is_set`, `postgres_a_delete_and_a_transition_queued_on_one_claim_end_as_they_queued_when_dsn_is_set` |
| A stale delete writes nothing | `postgres_a_stale_delete_writes_nothing_when_dsn_is_set` |
| A duplicate append that waited on the original cannot restore a claim deleted meanwhile | `postgres_a_duplicate_append_cannot_restore_a_claim_deleted_while_it_waited_when_dsn_is_set` |
| An operation id in flight for another claim is a conflict, and the second claim is untouched | `postgres_an_operation_id_in_flight_for_another_claim_is_a_conflict_when_dsn_is_set` |
| The wider ledger check is validated without blocking a writer | `postgres_the_migration_validates_its_wider_check_without_blocking_writers_when_dsn_is_set` |
| Concurrent migrators all succeed on the upgrade path | `postgres_concurrent_migrators_upgrade_the_earlier_schema_when_dsn_is_set` |
| A stub row's columns agree with its record, except the fence value, and drift is refused | `postgres_a_stub_row_holds_markers_and_the_fence_when_dsn_is_set` |
| Two callers racing the same operation both get its one result, whether the second is stopped at its first read, queued behind the first's write, or stopped between an erasure's two reads | `postgres_a_same_operation_racer_stopped_at_its_first_read_answers_the_winners_result_when_dsn_is_set`, `postgres_a_same_operation_racer_queued_behind_the_winner_answers_its_result_when_dsn_is_set`, `postgres_a_same_operation_racer_stopped_between_its_two_reads_answers_the_winners_result_when_dsn_is_set` |

Keyword search (issue #69) is one more clause of the same suite, run only by
a backend that reports the `keyword-search` capability, and a second file of
live-database proofs,
`crates/rakka-agent-knowledge-graph-postgres/tests/postgres_search_index_proofs.rs`:

| Property | Proven by |
| --- | --- |
| Admission precedes ranking: a claim the search does not admit (trust, classification, confidence, required capability, a stub, another scope) takes no hit slot; hits are ordered by score and then claim id | `keyword_search` (conformance clause; in-memory and PostgreSQL) |
| A store without the capability refuses a search instead of answering "nothing found" | `a_store_without_the_capability_refuses_search` |
| The earlier schema migrates in place without a rewrite, a fresh schema is created in the same shape, and a repeat migration alters nothing | `postgres_the_search_migration_rewrites_nothing_when_dsn_is_set`, `postgres_a_fresh_schema_is_created_in_the_migrated_shape_when_dsn_is_set`, `postgres_a_second_search_migration_alters_nothing_when_dsn_is_set` |
| An index a failed build left invalid is rebuilt; concurrent migrators of this build do not deadlock | `postgres_an_invalid_search_index_is_rebuilt_when_dsn_is_set`, `postgres_concurrent_search_migrators_do_not_deadlock_when_dsn_is_set` |
| Every statement of the earlier build still works on the migrated table | `postgres_every_earlier_statement_still_works_after_the_search_migration_when_dsn_is_set` |
| A tombstone clears the search words, from this build and from an earlier one, and a delete leaves no row | `postgres_tombstone_clears_the_search_words_when_dsn_is_set`, `postgres_an_earlier_tombstone_statement_clears_the_search_words_when_dsn_is_set`, `postgres_delete_leaves_no_row_when_dsn_is_set` |
| An index column that drifted from its record cannot put a claim in front of a reader the record would refuse | `postgres_a_drifted_capability_column_cannot_leak_a_claim_when_dsn_is_set`, `postgres_a_drifted_classification_column_cannot_leak_a_claim_when_dsn_is_set`, `postgres_drifted_search_words_cannot_surface_a_claim_when_dsn_is_set` |
| A claim an earlier binary appended is reported `unindexed`, and the indexing pass makes it searchable | `postgres_an_earlier_binarys_claim_is_reported_unindexed_when_dsn_is_set`, `postgres_the_indexing_pass_makes_an_earlier_claim_searchable_when_dsn_is_set` |
| The indexing pass is idempotent, bounded, scoped, skips a damaged record, and loses to a tombstone | `postgres_the_indexing_pass_is_idempotent_when_dsn_is_set`, `postgres_the_indexing_pass_clamps_its_limit_when_dsn_is_set`, `postgres_the_indexing_pass_stays_in_its_scope_when_dsn_is_set`, `postgres_the_indexing_pass_skips_a_damaged_record_when_dsn_is_set`, `postgres_a_tombstone_beats_the_indexing_pass_when_dsn_is_set`, `postgres_two_indexing_passes_at_once_index_every_claim_once_when_dsn_is_set` |
| The search reads the word index rather than scanning the scope | `postgres_search_uses_the_word_index_when_dsn_is_set` |
| A migrator that finds the migration lock held stops after the store's lock wait and names the holder's backend, without its application name, its query or the connection string; a waiter that cannot read the holder still says the lock was not acquired; a wait of zero is one try; it migrates once the holder's connection closes (issue #143; a test file of its own, `postgres_migration_lock_proofs.rs`, because the lock is one per database) | `postgres_a_migrator_stops_waiting_and_names_the_holder_when_dsn_is_set` |

A claim whose stored history is damaged (issue #138) has a third file of
live-database proofs,
`crates/rakka-agent-knowledge-graph-postgres/tests/postgres_damaged_history_proofs.rs`.
Each proof damages a claim's transition rows with a statement of its own:

| Property | Proven by |
| --- | --- |
| A tombstone and a delete of a claim missing a transition, the last or an earlier one, are refused `claim-history-damaged` on every attempt, and nothing is written | `postgres_a_claim_missing_its_last_transition_is_refused_as_damaged_when_dsn_is_set`, `postgres_a_claim_missing_an_earlier_transition_is_refused_as_damaged_when_dsn_is_set` |
| The same for a claim with a transition too many, for one with the right number of rows that are not the ones its record counts, and for one that counts no transition and has one | `postgres_a_claim_with_a_transition_too_many_is_refused_as_damaged_when_dsn_is_set`, `postgres_a_claim_with_the_right_number_of_wrong_transitions_is_damaged_when_dsn_is_set`, `postgres_a_claim_that_counts_no_transition_and_has_one_is_damaged_when_dsn_is_set` |
| The right ordinals are not enough: a row that is another claim's transition, the claim's own transition of another ordinal, or unreadable is damage, and the other claim is untouched | `postgres_a_row_that_is_not_the_claims_own_transition_is_damage_when_dsn_is_set` |
| A row from a schema newer than the binary reads is refused with the schema's code and not called damage, in a store that opted in too | `postgres_a_transition_from_a_newer_schema_is_not_called_damage_when_dsn_is_set` |
| A transition that lands between an erasure's two reads is a race and never damage, without a pause: the history read waits on a table lock whose holder lands the transition | `postgres_a_transition_between_an_erasures_two_reads_is_a_race_when_dsn_is_set` |
| The retention sweep counts each damaged claim and deletes the healthy claim behind them | `postgres_the_sweep_counts_damaged_claims_and_goes_on_when_dsn_is_set` |
| A store that opted in deletes a damaged claim and clears the stored result of the transition it has no row for, and leaves a neighbour's stored result that mentions the claim | `postgres_an_opted_in_store_deletes_a_damaged_claim_whole_when_dsn_is_set` |
| A store that opted in clears no stored result that a stray row names and that is another claim's | `postgres_an_opted_in_erasure_clears_no_other_claims_stored_result_when_dsn_is_set` |
| A store that opted in tombstones a damaged claim and deletes the stub; a store that did not refuses the stub's delete | `postgres_an_opted_in_store_tombstones_a_damaged_claim_when_dsn_is_set` |
| A transition that lands after the opted-in erasure read the ledger is not missed: the fence stops the statement and the next attempt clears its stored result | `postgres_a_transition_after_the_ledger_read_is_not_missed_when_dsn_is_set` |
| A stored result that mentions the claim and cannot be parsed stops the opted-in erasure, by the name of its operation, and nothing is written | `postgres_an_unreadable_stored_result_stops_the_opted_in_erasure_when_dsn_is_set` |
| The sweep through an opted-in store deletes a damaged claim whose history ends where its record says, and only counts the rest: a missing last transition, and a claim, a stub and a proposed claim with entries behind their history | `postgres_the_sweep_through_an_opted_in_store_deletes_what_it_can_age_when_dsn_is_set` |
| Opting in changes nothing for a claim whose history is whole | `postgres_an_opted_in_store_passes_the_erasure_clauses_when_dsn_is_set` |

The sweep's own handling of a damaged claim is held on the in-memory store
by `crates/rakka-agent-knowledge-graph/tests/retention_damaged_history.rs`,
through a store that answers as a damaged backend does.

Verified on 2026-11-25 against PostgreSQL 16.14 with pgvector 0.8.5, with
`RAKKA_POSTGRES_PGVECTOR_REQUIRED=1`: the graph crate's seven test files pass
with no skips (9 backend proofs, 32 conformance clauses, 16 damaged-history
proofs, 18 erasure proofs, 1 migration-lock proof, 28 search-index proofs, 13
semantic-search proofs). Against PostgreSQL 17.5, which has no pgvector, the
same files pass, and twelve tests of meaning-based search announce that they
did not run: ten semantic-search proofs and two conformance clauses.

## Repeatable commands

```sh
cargo test -p rakka-agent --test memory_store_contract
cargo test -p rakka-agent --test memory_scope_fence
cargo test -p rakka-agent --test memory_guardrail_chain_consistency
cargo test -p rakka-agent --test communal_claim_retrieval
cargo test -p rakka-agent --test communal_read_grant
cargo test -p rakka-agent --test communal_run_grant
cargo test -p rakka-agent --test communal_snapshot_record
cargo test -p rakka-agent --test memory_retention
cargo test -p rakka-agent --test secret_exclusion
cargo test -p rakka-agent --test executor_isolation
cargo test -p rakka-agent --test tenant_isolation

# The store tiers, against any PostgreSQL:
RAKKA_POSTGRES_TEST_DSN=postgres://postgres:postgres@localhost:5432/postgres \
  cargo test -p rakka-agent-postgres --test memory_conformance

# The communal graph's contract, erasure, retention and search included:
cargo test -p rakka-agent-knowledge-graph --test knowledge_graph_conformance
cargo test -p rakka-agent-knowledge-graph --test communal_retrieval
cargo test -p rakka-example-multi-agent-goal-acceptance --test communal_read_path
RAKKA_POSTGRES_TEST_DSN=postgres://postgres:postgres@localhost:5432/postgres \
  cargo test -p rakka-agent-knowledge-graph-postgres

# Search by meaning, its embedding pass and its executor:
cargo test -p rakka-agent-knowledge-graph --test claim_embedding_pass
cargo test -p rakka-agent-knowledge-graph --test claim_append_executor
cargo test -p rakka-example-multi-agent-goal-acceptance --test communal_semantic_read_path

# The whole contract, against a pgvector-enabled image, with no silent skips.
# CI runs both crates this way:
RAKKA_POSTGRES_TEST_DSN=postgres://postgres:postgres@localhost:5433/postgres \
RAKKA_POSTGRES_PGVECTOR_REQUIRED=1 \
  cargo test -p rakka-agent-postgres --test memory_conformance
RAKKA_POSTGRES_TEST_DSN=postgres://postgres:postgres@localhost:5433/postgres \
RAKKA_POSTGRES_PGVECTOR_REQUIRED=1 \
  cargo test -p rakka-agent-knowledge-graph-postgres
```

## Production interpretation

Passing these means each claim in the tables above is test-backed at the
fidelity its row names. It does not remove the need for an authenticating
ingress, a real worker-pool and sandbox implementation behind the execution
classes, a credential issuer that does not echo secrets in its errors, or the
telemetry and Collector validation slices 6.3a and 6.3b own.
