# Couch telemetry

`couch daemon`, `couch agent` and `couch-operator` use go-faster/sdk. They log
JSON to stderr under `couch-daemon`, `couch-agent` and `couch-operator`.
Set `OTEL_SERVICE_NAME` to override the name.

## Local collector

Start an OpenTelemetry Collector with the [example configuration](../examples/otel-collector.yaml).
It prints received signals and listens on loopback.

```sh
otelcol --config examples/otel-collector.yaml
```

Set these variables before starting each Couch process. The endpoint must
be reachable from that process. For a lab with separate nodes, set
`COUCH_OTLP_LISTEN` on the collector to its lab interface and use that
address in the endpoint.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_METRIC_EXPORT_INTERVAL=1000
```

The endpoint enables all three exporters. Set an individual
`OTEL_METRICS_EXPORTER`, `OTEL_TRACES_EXPORTER`, or `OTEL_LOGS_EXPORTER`
to `none` to disable that signal. For local Prometheus scraping, set
`OTEL_METRICS_EXPORTER=prometheus` and `METRICS_ADDR=127.0.0.1:9464`.

## Delivery signals

| Metric | Meaning |
| --- | --- |
| `couch_queue_depth` | Jobs waiting for the worker |
| `couch_jobs` | Finished jobs by outcome |
| `couch_recoveries` | Interrupted assignments encountered at restart |
| `couch_delivery_bytes` | Origin, multicast data, parity, and HTTP fallback bytes by path |
| `couch_phase_duration` | Seconds by phase and outcome, including total attempt time |
| `couch_agent_jobs`, `couch_agent_blobs` | Receiver outcomes |
| `couch_agent_duration` | Seconds to receive and register an image |
| `couch_http_duration` | Coordinator request seconds by route template and status |

The serial daemon records totals once at job completion, including failed attempts.
The [job status](containerd-image.md#read-delivery-accounting) retains the
last checkpoint for an interrupted attempt. HTTP fallback time can overlap
the other phases.

The daemon passes the job's W3C trace context to persistent agents in the
job offer. Find `couch.job` and its source, probe, delivery, and receiver
spans in the same trace. Structured logs include job and attempt IDs for
correlation. Metric labels use bounded values.

## Shared image accounting

The shared daemon counts completed jobs individually. It records
`couch_delivery_bytes` once per wave using the physical sessions and
registry responses. Each job's `shared` report repeats the wave totals.
Use one report per attempt ID when aggregating across jobs.

| Metric | Meaning |
| --- | --- |
| `couch_shared_bytes` | Requested, unique, coalesced and retry bytes by kind |
| `couch_registry_gets` | Successful HTTP GET responses, including short reads, by initial or retry |
| `couch_logical_casts` | Blob sessions that sent multicast payload |
| `couch_queue_age` | Seconds from job admission to preparation |
| `couch_acquisition_duration` | Seconds waiting for a worker and executing acquisition |
| `couch_blob_subscribers` | Job count per distinct blob |
| `couch_staging_queue_depth` | Tasks waiting for acquisition |
| `couch_staging_bytes` | Verified bytes staged by workers for the active wave |
| `couch_acquisition_slots` | Reserved slots and total capacity |
| `couch_acquisition_peak` | Peak reserved slots per wave |

Requested bytes count each distinct descriptor once per job. Unique bytes
count it once per wave. Their difference measures coalesced demand even
when a cache hit avoids a download. Retry bytes include the response bodies
of subsequent GETs for the same digest and are part of origin bytes.
Per-blob `work` in job status includes the subscriber count, wait and fetch
times, GETs and byte counts. The [shared lab](../test/e2e/README.md)
compares these records with the registry logs.
