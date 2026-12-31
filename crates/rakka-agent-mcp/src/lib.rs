//! Remote MCP servers as Rakka tools, under three conditions the host holds
//! as invariants: the transport client is injected and every attempt's
//! server URL passes a required egress check before a client exists; no
//! child process runs without a deployment-supplied launcher; descriptors are
//! release data synced at publish time, and the only credential path is the
//! binding's logical reference resolved by the dispatcher inside the attempt.
//!
//! Module map:
//! - `binding`: server ids, transports, tool policies, the binding record, and
//!   its refusals.
//! - `client`: per-attempt rmcp client construction shared by the sync and the
//!   executor — the egress seam and the check every outbound connection
//!   passes, credential to header, protocol negotiation, the peer-agent rule,
//!   error mapping.
//! - `sync`: `sync_mcp_descriptors` (and `sync_mcp_descriptors_over`, the
//!   launcher path's), the stored descriptor set, hint narrowing, staleness.
//! - `listing`: `list_mcp_tools`, every tool a server lists under the sync's
//!   rules, marked where a sync would refuse it, stored nowhere.
//! - `executor`: `McpDispatchToolExecutor`, the schema recheck, result
//!   mapping.
//! - `artifacts` — the `&self` sink an executor writes an over-large result
//!   through.
//! - `launcher`: the child-process seam and (feature `child-process`) the
//!   unsandboxed reference launcher.
//! - `quiet`: what a server says, taken out where rmcp would log it.
//! - `testkit` (feature `testkit`): the in-process fake server and counting
//!   client.
//!
//! MCP is never an agent-to-agent channel ([specification 14.4]); a server
//! that identifies as a Rakka agent is refused.
//!
//! [specification 14.4]: ../../../docs/plans/rakka-agent/spec.md

#![forbid(unsafe_code)]

mod artifacts;
pub mod binding;
pub mod client;
pub mod executor;
pub mod launcher;
pub mod listing;
mod quiet;
pub mod sync;
#[cfg(feature = "testkit")]
pub mod testkit;

pub use artifacts::{McpArtifactFuture, McpArtifactSink, McpArtifacts};
pub use binding::{
    McpDescriptorRefresh, McpRegistrationError, McpServerBinding, McpServerId, McpToolPolicy,
    McpTransport, MCP_ATTEMPT_TIMEOUT_DEFAULT_MS, MCP_CLIENT_NAME, MCP_DEFAULT_PROTOCOL_VERSIONS,
    MCP_DESCRIPTOR_RECHECK_TTL_DEFAULT_MS, MCP_DESCRIPTOR_SCHEMA_MAX_BYTES,
    MCP_INLINE_RESULT_MAX_BYTES, MCP_KNOWN_PROTOCOL_VERSIONS, MCP_LIST_PAGES_MAX,
    MCP_META_IDEMPOTENCY_KEY, MCP_PEER_AGENT_SERVER_PREFIX, MCP_SERVER_NAME_MAX_BYTES,
    MCP_SESSION_CLOSE_BOUND_MS, MCP_SYNC_TIMEOUT_DEFAULT_MS, MCP_TOOL_ERROR_DETAIL_MAX_BYTES,
    MCP_TOOL_ID_PREFIX,
};
pub use client::{McpAllowAllEgress, McpClientError, McpEgressCheck};
pub use executor::{mcp_artifact_store, McpArtifactStore, McpDispatchToolExecutor};
pub use launcher::{McpChildProcessLauncher, McpChildTransport, McpLaunchError, McpLaunchFuture};
#[cfg(feature = "child-process")]
pub use launcher::{TokioChildProcessLauncher, MCP_LAUNCH_SPEC_MAX_BYTES};
pub use listing::{
    list_mcp_tools, list_mcp_tools_within, McpListedTool, McpListedToolRefusal, McpToolListing,
};
pub use sync::{
    mcp_descriptor_staleness, sync_mcp_descriptors, sync_mcp_descriptors_over,
    sync_mcp_descriptors_over_within, sync_mcp_descriptors_within, McpDescriptorSet,
    McpDescriptorStaleness, McpSyncError, McpSyncedDescriptor, McpToolAnnotations,
    MCP_DESCRIPTOR_SET_SCHEMA_VERSION,
};
