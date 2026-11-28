# Architecture and Operations

| Component | Responsibility |
| --- | --- |
| Control API (.NET) | Stores scenarios, immutable run snapshots, and assignments in its own PostgreSQL database. Manages agents over bidirectional gRPC streams. |
| Load Agent (Go) | Maintains a control session, schedules HTTP requests, and publishes measurement batches to Kafka. |
| Results Service (.NET) | Receives run manifests over gRPC, consumes measurements from Kafka, and serves reports and time series from its own PostgreSQL database. |
| Demo Target (Go) | Provides a configurable HTTP endpoint for testing latency, response codes, and timeouts. |
| Prometheus | Scrapes application `/metrics` endpoints and discovers additional agents through Compose DNS. |

Control API divides the request rate among available agents and coordinates a common start time. Assignments are governed by leases. If an agent loses contact with the coordinator, it stops starting requests when the lease expires and drains in-flight requests within a time limit. Delivery buffers are bounded.

Agents publish `ResultBatch` messages to `latencystorm.results.v1` using the assignment ID as the message key. Results Service stores measurements and aggregates atomically, deduplicates batches, and commits Kafka offsets after storing the data or recording a rejection. Run, assignment, and agent IDs are available in structured logs.

## Interpreting Reports

- `scheduled` counts planned request slots. The agent counts each processed slot as `started` or `skipped`. Skips indicate that the concurrency limit was reached or that the scheduler fell behind.
- Observed start and completion rates use different time windows. The report counts timeouts, transport failures, and HTTP response codes separately.
- Overall p50, p95, and p99 are estimates computed from merged histogram buckets. An empty sample returns `null`. Values beyond the highest bucket are marked as `overflow`.
- Run status and report completeness are independent. `Collecting` means batches are still expected. `Incomplete` includes the available data and the reasons for missing or invalid data. `Complete` means the required sequence of batches has been collected.

## Observability

`/health` checks whether the application responds. `/ready` checks whether it is ready to serve requests. Prometheus scrapes metrics every five seconds.

| Signal | PromQL |
| --- | --- |
| Application availability | `up{job="latencystorm"}` |
| Configured request rate | `sum(latencystorm_generator_target_rps)` |
| Observed request start rate | `sum(rate(latencystorm_generator_started_total[30s]))` |
| Slots skipped because of the concurrency limit | `rate(latencystorm_generator_skipped_concurrency_total[30s])` |
| p95 HTTP latency | `histogram_quantile(0.95, sum by (le) (rate(latencystorm_generator_http_duration_seconds_bucket[30s])))` |
| Result queue depth | `latencystorm_generator_queue_size` |
| Registered agents | `latencystorm_control_agents_available` |

To run a controlled test, change `DEMO_DELAY_MS`, `DEMO_STATUS_CODE`, or `DEMO_ERROR_RATE` in the environment file and recreate Demo Target with Compose. A delay of 250 ms and a `requestTimeoutMs` of 50 should produce timeouts. Check container status with `docker compose ps` and inspect logs with `docker compose logs`.

## Deployment Limits

The stack supports one active run at a time, one HTTP request definition per scenario, and a constant configured request rate. The observed rate depends on agent resources, target latency, and the concurrency limit. Compose binds the published HTTP ports to loopback.

Deployments outside the local stack require network isolation and agent egress restrictions, authentication and TLS for control interfaces, secret management, durable Kafka storage, PostgreSQL backups, and monitoring. The services lack built-in authorization and tenant isolation.

Database migrations run when services start. Preserve applied SQL file names and contents so the migration checksum verification succeeds.
