# Rakka V1 Observability Exporters

Slice V1F adds production-oriented exporter adapters on top of Rakka's backend-neutral metrics model. Runtime crates still record observations through `rakka_core::MetricsRecorder`; applications decide which exporter routes to expose and which production collector receives them.

## Metrics Boundary

`rakka-core` remains the canonical metrics boundary:

- metric names are defined as stable constants such as `METRIC_HTTP_REQUEST_LATENCY_MS`, `METRIC_GRPC_REQUEST_LATENCY_MS`, `METRIC_STREAM_PRESSURE`, and `METRIC_REMOTE_FAILURES`;
- observations are recorded as counters, gauges, and histograms with string attributes;
- `InMemoryMetricsRecorder` remains the test/example recorder;
- production exporters consume `MetricsSnapshot` values instead of coupling runtime crates to a specific backend.

The current exporter helpers are:

- `rakka_core::export_prometheus_text` for Prometheus text exposition;
- `rakka_core::export_open_telemetry_metrics` for a serializable OpenTelemetry-oriented bridge model;
- `rakka_http::prometheus_metrics_route` for a GET `/metrics` style route;
- `rakka_http::open_telemetry_metrics_json_route` for a JSON bridge route;
- `rakka_http::OperationalSnapshotRegistry` and `rakka_http::operational_snapshots_route` for named operational JSON snapshots.

Coordinated shutdown records through the same boundary when it is created by
`ActorSystem` or by `CoordinatedShutdown::with_metrics`:

- `METRIC_SHUTDOWN_RUNNING` reports whether a shutdown run is active;
- `METRIC_SHUTDOWN_PHASE_DURATION_MS` records phase latency with system, phase, reason, and status;
- `METRIC_SHUTDOWN_TASK_DURATION_MS` records task latency with system, phase, task, reason, and status;
- `METRIC_SHUTDOWN_TASK_FAILURES` counts failed shutdown tasks;
- `METRIC_SHUTDOWN_TIMEOUTS` counts task and phase deadline expirations.

## Prometheus Export

Rakka's canonical metric names use dots, for example `rakka.http.request.latency_ms`. Prometheus metric identifiers cannot contain dots, so the exporter maps dots and other unsupported characters to underscores. The canonical metric remains visible in the `# HELP` line.

Example mapping:

```text
rakka.http.request.latency_ms -> rakka_http_request_latency_ms
rakka.remote.failures -> rakka_remote_failures
```

Counters are summed by metric name and label set. Gauges export the latest value by metric name and label set. Histograms export summary-compatible `_count` and `_sum` series. This is unchanged by the OpenTelemetry bridge's bucket support below: the Prometheus text format's histogram type needs bucket boundaries at scrape time for every series, and the recorder is deliberately backend-neutral, so the summary form remains what a scrape sees.

## OpenTelemetry Bridge

`export_open_telemetry_metrics` returns a serializable bridge object with:

- resource attributes such as `service.name`, `service.namespace`, `deployment.environment`, and Kubernetes pod identity;
- canonical Rakka metric names;
- instrument kind: counter, gauge, or histogram;
- cumulative temporality;
- data points with attributes and either scalar values or histogram count/sum.

This deliberately avoids depending on one OpenTelemetry SDK version inside Rakka v1. Applications can map the bridge into their chosen OpenTelemetry SDK, collector, or OTLP exporter.

### Units and histogram buckets

A `MetricsSnapshot` records observations, not instruments: it holds a name, a kind, a value, and attributes, and nothing that could say what unit a value is in or where a distribution's buckets fall. Those facts belong to the domain that declared the instrument.

`export_open_telemetry_metrics_with_instruments` takes that declaration as a borrowed `OpenTelemetryInstrumentView { name, unit, bucket_boundaries }` per metric and, for the metrics it names:

- stamps the UCUM-compatible unit onto `OpenTelemetryMetric::unit`; and
- buckets each histogram observation against the declared boundaries, emitting `bucket_boundaries` alongside a `bucket_counts` vector one entry longer — the trailing entry is the OTLP `+Inf` overflow bucket.

Both fields are additive and `#[serde(default)]`, so a bridge record produced before they existed still decodes. A metric the catalogue does not name exports exactly as `export_open_telemetry_metrics` exports it — count and sum, no unit — so a partial catalogue degrades a series rather than dropping it. `export_open_telemetry_metrics` is now that call with an empty catalogue, and its output is unchanged.

**Exemplars are not represented in the bridge, by decision.** An exemplar links a retained raw measurement to the trace and span active when it was recorded, and an OpenTelemetry SDK collects them by reading an ambient span from the current context. Rakka has no ambient span context — trace context is passed explicitly as a value through durable records — so `MetricsRecorder::record_histogram` has no trace identity to read, and giving it one would put trace identifiers into a core metrics trait that has deliberately stayed free of them. Exemplars are therefore attached by the application-owned OpenTelemetry SDK at the binary boundary, which is where the semantic conventions place them ("when supported by the application SDK and backend"). This is a recorded mapping, not a silent drop. `examples/agent-otlp-export-acceptance` is that boundary: it maps `OpenTelemetryDataPoint`'s bucket boundaries and counts onto the SDK's `HistogramDataPoint` and fills its `exemplars` field from a bounded reservoir fed by closed `AgentTelemetrySegment` values — the one place in the system where a measurement and a trace identity are in the same value. Which segment class supplies which histogram's exemplar is declared in that example's `EXEMPLAR_SOURCES` and recorded in [`rakka-agent-telemetry-validation-matrix.md`](rakka-agent-telemetry-validation-matrix.md).

Tracing remains based on the `tracing` crate. HTTP and gRPC adapters create request-boundary spans, stream helpers create stream pipeline spans, and remoting emits connection/failure events under `rakka.*` targets. Applications that want OpenTelemetry traces should install a `tracing` subscriber with an OpenTelemetry layer at the binary boundary.

## Operational Snapshots

`OperationalSnapshotRegistry` is a small named-provider registry for JSON diagnostics. It is intentionally generic so applications can register the state they actually own:

```rust
let snapshots = rakka_http::OperationalSnapshotRegistry::new();

snapshots.register_snapshot("actor_system", {
    let system = system.clone();
    move || system.record_metrics()
});

snapshots.register_snapshot("kubernetes_health", {
    let health = health.clone();
    move || health.snapshot()
});

rakka_http::register_coordinated_shutdown_snapshot(
    &snapshots,
    system.coordinated_shutdown(),
);
```

An actor system snapshot lists the actors that have not terminated, in the order
they started. `total_actors` counts every actor ever started. `record_metrics()`
records a mailbox depth for each listed actor, and one last depth of zero for an
actor that had messages queued at the previous call and has stopped since. The
end of one actor is on its own `ActorRef::snapshot()`, or in the `ActorTerminated`
notice its watchers receive.

Common snapshot providers include actor system snapshots, coordinated shutdown
state, cluster membership operational snapshots, shard ownership snapshots,
process actor status, stream status, Kubernetes health, HTTP/gRPC adapter state,
and application-specific service state.

## Cardinality Guidance

Keep labels bounded and operationally meaningful:

- Prefer route templates such as `/cart/:id` or `/counter/add`; do not use raw request paths with unbounded ids.
- Prefer actor system names and actor role names; avoid full per-entity actor paths when entity ids are high cardinality.
- Prefer entity type and owning node for sharding metrics; avoid entity id labels for hot paths.
- Prefer process role names such as `legacy-calculator`; avoid command arguments, PIDs, temp paths, or user-provided filenames.
- Prefer stable error codes from Rakka error types; avoid full error messages as labels.
- Use Kubernetes pod, namespace, and node identity as resource attributes rather than repeating them on every high-frequency metric label set.

## Example

The edge gateway example exposes Prometheus text metrics, OpenTelemetry bridge JSON, and named operational snapshots through its in-process router:

```sh
cargo run -p rakka-example-edge-gateway
```

Expected output includes:

```text
Observability routes exposed /metrics, /otel/metrics, and /snapshots.
```

## Validation

Run focused exporter and route tests:

```sh
cargo test -p rakka-core --test observability_exporters
cargo test -p rakka-http --test observability_routes
```

Run the example:

```sh
cargo run -p rakka-example-edge-gateway
```
