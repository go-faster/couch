# Couch telemetry

`couch daemon` and `couch agent` use go-faster/sdk. They log JSON to stderr
and default to the service names `couch-daemon` and `couch-agent`.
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

The daemon records totals once at job completion, including failed attempts.
The [job status](containerd-image.md#read-delivery-accounting) retains the
last checkpoint for an interrupted attempt. HTTP fallback time can overlap
the other phases.

The daemon passes the job's W3C trace context to persistent agents in the
job offer. Find `couch.job` and its source, probe, delivery, and receiver
spans in the same trace. Structured logs include job and attempt IDs for
correlation. Metric labels use bounded values.
