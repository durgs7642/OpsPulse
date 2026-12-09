# OpsPulse

## 1. Project summary

OpsPulse is a resume project for real-time service anomaly detection and root
cause analysis. It simulates service telemetry, detects anomalous metrics,
groups related signals into incidents, and presents validated RCA results.
This file is the project source of truth and session handoff.

## 2. Tech stack

- Node.js 20, TypeScript (strict), Fastify, Zod, WebSocket, KafkaJS
- Python 3.11, scikit-learn Isolation Forest, joblib
- Kafka, PostgreSQL + TimescaleDB
- React, Vite, TypeScript, Recharts
- Docker Compose, GitHub Actions, Vitest, pytest
- No FastAPI

## 3. Architecture

Simulator -> Kafka (`metrics`, `logs`) -> Node ingestion -> TimescaleDB.
The Python ML worker consumes `metrics`, combines a z-score baseline with an
Isolation Forest, then publishes `anomalies`. The incident service groups
anomalies, determines severity, adds context, and publishes `incidents`.
The RCA worker creates LLM-assisted, Zod-validated JSON. Fastify serves the
API and WebSocket updates to the React dashboard.

Simulated services: `auth`, `payment`, `order`, `inventory`.
Dependencies: `order -> payment -> auth`; `order -> inventory`.

## 4. Status table

| Phase | Scope                            | Status      |
| ----- | -------------------------------- | ----------- |
| 0     | Setup                            | COMPLETE    |
| 1     | Infrastructure                   | COMPLETE    |
| 2     | Simulator                        | COMPLETE    |
| 3     | Reliable Kafka pipeline          | IN PROGRESS |
| 4     | Anomaly detection and evaluation | NOT STARTED |
| 5     | Incident service                 | NOT STARTED |
| 6     | LLM RCA                          | NOT STARTED |
| 7     | API                              | NOT STARTED |
| 8     | Dashboard                        | NOT STARTED |
| 9     | Alerts, load test, CI, deploy    | NOT STARTED |
| 10    | Documentation                    | NOT STARTED |

## 5. Current task

Phase 3 Task 2 complete: ingestion validates Kafka events and bulk-inserts
metrics/logs into TimescaleDB. Waiting for `next` to add reliability handling.

## 6. Next steps

Phase 0-2 are complete. Phase 3 Task 1-2 are complete. On `next`, implement
Task 3: DLQ, backoff, and commits only after successful DB writes.

## 7. Repo map

- Root: `AI_README.md`, npm manifests/scripts, TS configs, ESLint/Prettier,
  `.gitignore`, `.env.example`.
- Infra: `docker-compose.yml`; `db/init.sql`; `scripts/create-kafka-topics.mjs`.
- Shared: `shared/src/{schemas,db,kafka,index}.ts`; Zod, `pg`, KafkaJS exports.
- Node workspaces: `shared/` and `services/{simulator,ingestion,incident-service,rca-worker,api}/`; ingestion parser/writer in `services/ingestion/src/`.
- Simulator: generators, faults, Kafka producer, and runner in `services/simulator/src/`.
- Simulator support: `services/simulator/src/{random,ground-truth}.ts`.
- Simulator tests: `services/simulator/test/generators.test.mjs` (Node test runner).
- Ingestion tests: `services/ingestion/test/ingestion.test.mjs`.
- Other: `dashboard/` (empty); `ml-worker/`, `db/`, `tests/`, `docs/`.

## 8. How to run

From the project root in PowerShell, create `.env` from the example only if
you do not already have a local config, then install and validate:

```powershell
if (-not (Test-Path .\.env)) { Copy-Item .env.example .env }
npm ci
npm run build
npm run typecheck
npm run lint
npm run format:check
npm test
docker compose config --quiet
docker compose up -d --wait
docker compose ps
npm run topics:create
```

Verify database initialization and Kafka topics:

```powershell
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "\dt"
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY hypertable_name;"
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "SELECT service, fault_type, start_time, end_time FROM ground_truth ORDER BY start_time DESC LIMIT 10;"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

The SQL commands use `.env.example` database name/user defaults; substitute
your `POSTGRES_DB` and `POSTGRES_USER` if changed. Kafka is reachable from host
applications at `localhost:9092` and from containers at `kafka:29092`;
TimescaleDB uses `POSTGRES_PORT` (5432 by default); Kafka UI is at
`http://localhost:8080`. If the PostgreSQL host port is occupied, set
`POSTGRES_PORT` to a free port and update the port in `DATABASE_URL` to match.
Use `docker compose down` to stop containers while retaining named-volume
data. `.env` is local-only and ignored by Git.

The simulator reads `EVENTS_PER_SEC` from `.env` (default `1`) and emits that
many metric events and log events per service per second. It prints each batch
and publishes to Kafka topics `metrics` and `logs` using service keys. Start
Kafka and create topics first; normal fault mode also requires a healthy DB.
Run `npm run simulator` and stop it with Ctrl+C. Build first with
`npm run build`.
Start ingestion with `npm run start --workspace=@opspulse/ingestion`.
Faults default to random 1-3 minute intervals and last 1-3
minutes; `FAULT_FREQUENCY_SECONDS` sets the mean interval (default 120, sampled
between 50%-150%). Faulted services emit degraded metrics and matching ERROR
logs. Payment cascades also degrade order. `SIMULATOR_SEED` reproduces values
and metric/log IDs; fault IDs remain unique across runs. Run
`npm run simulator -- --no-faults` to disable faults and DB access for clean
training data; it still publishes events to Kafka. Normal fault mode requires
reachable `DATABASE_URL` and inserts each started fault idempotently into
`ground_truth`.

## 9. Env vars (names only)

Environment variable names:

- App: `NODE_ENV`, `PORT`, `KAFKA_BROKERS`, `DATABASE_URL`, `ML_MODEL_PATH`,
  `LLM_API_KEY`, `INGESTION_GROUP_ID`, `EVENTS_PER_SEC`, `FAULT_FREQUENCY_SECONDS`,
  `SIMULATOR_SEED`.
- Kafka: `KAFKA_IMAGE`, `KAFKA_PORT`, `KAFKA_ADVERTISED_HOST`,
  `KAFKA_CLUSTER_ID`, `KAFKA_UI_IMAGE`, `KAFKA_UI_PORT`.
- Database: `TIMESCALE_IMAGE`, `POSTGRES_DB`, `POSTGRES_USER`,
  `POSTGRES_PASSWORD`, `POSTGRES_PORT`.

`.env.example` contains placeholder values only. Keep real secret values in
the local `.env`, which is ignored by Git.

## 10. Kafka topics + message schemas

Required topics: `metrics`, `logs`, `anomalies`, `incidents`,
`metrics.dlq`, `logs.dlq`. Create them after Kafka is healthy with
`npm run topics:create`. The script is safe to rerun and uses replication
factor 1 for the single-broker local stack.

| Topic         | Partitions |
| ------------- | ---------: |
| `metrics`     |          3 |
| `logs`        |          3 |
| `anomalies`   |          1 |
| `incidents`   |          1 |
| `metrics.dlq` |          1 |
| `logs.dlq`    |          1 |

Shared Zod schemas currently define payload shapes for the four event types;
DLQ shape is still a proposal.

- `metrics` (`MetricEvent`): `{ eventId, time, service, cpu, memory, latencyMs, errorRate }`
- `logs` (`LogEvent`): `{ eventId, time, service, level, message, traceId? }`
- `anomalies` (`AnomalyEvent`): `{ schemaVersion: 1, anomalyId, detectedAt, service, metric, observedAt, value, score, method }`
- `incidents` (`Incident`): `{ schemaVersion: 1, incidentId, occurredAt, services, severity, anomalyIds, summary? }`
- DLQ records: original payload plus `{ failedAt, sourceTopic, error }`

Use the affected service as the initial Kafka message key where available to
preserve per-service ordering. Revisit keying/partition strategy during
reliability and load-test work.

Event timestamps are ISO-8601 strings with an explicit timezone. Metric CPU
and memory are percentages (0-100), error rate is a fraction (0-1), and
latency is non-negative milliseconds. Event schemas reject unknown fields.

## 11. DB schema

`db/init.sql` enables TimescaleDB and creates:

- `metrics` hypertable: `time`, `event_id`, `service`, `cpu`, `memory`,
  `latency_ms`, `error_rate`; composite primary key `(time, event_id)` for
  idempotent inserts at a given event timestamp.
- `logs` hypertable: `time`, `event_id`, `service`, `level`, `message`,
  `trace_id`; composite primary key `(time, event_id)`.
- `anomalies`: `anomaly_id`, detection/observation times, service, metric,
  value, score, and detection method.
- `incidents`: `incident_id`, service, start/end times, severity, status,
  context JSONB, root cause, confidence, affected services, suggested fix,
  and RCA status.
- `ground_truth`: ID, service, fault type, and start/end times.

The hypertable primary keys include the partitioning `time` column as required
by TimescaleDB unique-index rules. Service/value/status fields have checks;
indexes cover service/time lookups, incident status/severity, trace IDs, and
JSONB context. Docker mounts this SQL as the Postgres entrypoint init script;
it runs only when the database data directory is first initialized. To apply
later schema changes to an existing database, use a migration rather than
expecting the init script to rerun.

## 12. Decisions log

- Use private npm workspaces, strict NodeNext TypeScript project references,
  ESLint, and Prettier; keep `dashboard/` empty until its phase.
- Derive TypeScript contracts from shared Zod schemas. Bound telemetry values
  by units, use stable UUIDs for anomaly/incident links, and leave model scores
  unbounded because scoring scales differ.
- Timescale hypertable keys include time and `event_id`, enabling retry-safe
  inserts while meeting unique-index rules. Index service/time and incident
  status/severity/context queries.
- Create local Kafka topics with `--if-not-exists`, RF=1, three partitions for
  telemetry, and one for derived/DLQ streams. Use service keys where applicable.
- Ingestion validates topic-specific Zod contracts and bulk inserts up to 100
  events or flushes after 1 second; composite event keys make inserts idempotent.
- Build the DB pool from `DATABASE_URL` and KafkaJS client from
  comma-separated `KAFKA_BROKERS`; fail fast on missing config and leave
  connect/disconnect lifecycle to each service.
- Generate simulator metrics from per-service profiles with an injectable
  random source, Gaussian noise, and UTC-aligned 24-hour sine wave; validate
  event contracts through shared types. Native Node tests avoid a new test
  dependency and run after the TypeScript workspace build.
- Print simulator events as tagged JSON lines to stdout; the integer
  `EVENTS_PER_SEC` rate applies to both metric and log events for each service
  per one-second tick. Read `.env` with Node's `--env-file` flag and default
  to one event of each type per service.
- Sample fault start intervals uniformly between 1 and 3 minutes and durations
  uniformly between 1 and 3 minutes. Memory leakage ramps linearly to a 35
  percentage-point increase; latency and error faults raise their corresponding
  metrics. A payment cascading failure degrades payment and its order dependent
  and emits ERROR log evidence for both.
- Use a seeded PRNG for telemetry, log/metric IDs, and fault selection when
  `SIMULATOR_SEED` is set; keep fault IDs OS-generated so DB primary keys stay
  unique across repeated seeded runs. In no-fault mode, skip scheduling and DB.
  Persist started faults with `ON CONFLICT DO NOTHING` for retry idempotency.
- Kafka decouples ingestion, detection, grouping, and RCA; Timescale stores
  telemetry and PostgreSQL stores incidents. ML combines z-score and Isolation
  Forest and must be evaluated; Python worker uses no FastAPI.
- Topic/DB contracts are initial proposals. Keep secrets out of source control;
  ignore local env, dependencies, build output, and model artifacts.

## 13. Known issues

- Runtime services beyond simulator/ingestion and deployment remain
  unimplemented. Host PostgreSQL may occupy 5432; this machine uses 55439.
  Node 20 remains untested.
- Docker's init script runs only for a fresh data directory; later schema
  changes need migrations. The SQL was runtime-tested in a disposable
  TimescaleDB container, not the persistent Compose service.
- Kafka 3.9 emits informational metric-name collision warnings for the
  required dotted `.dlq` topic names; topic creation succeeds.
- Ingestion currently leaves Kafka offsets uncommitted; Task 3 must add
  DB-acknowledged manual commits, DLQ handling, and exponential retries.
- `.env.example` variable ownership and defaults are provisional; confirm
  service-specific configuration as infrastructure is implemented.
- Topic payloads, database details, service configuration, and evaluation
  criteria need validation during their respective phases.

## 14. Results and metrics (for resume)

No application performance results yet. Phase 0 build, typecheck, lint,
format, workspace imports, and metric validation passed; install audit reported
0 vulnerabilities. Checks used Node 22.17.0 (Node 20 untested). Phase 1 SQL
created five tables/two hypertables; duplicate `(time, event_id)` inserts
leave one row. Full Compose verification: Kafka and TimescaleDB healthy, Kafka
UI HTTP 200, all five tables/two hypertables present, and six topics with
expected partitions (3 for metrics/logs; 1 for others). Shared helper config
smoke checks passed; the Kafka helper also connected live and listed all six
topics. Host PostgreSQL Pool connection was blocked because a local PostgreSQL
process owns port 5432; in-container DB verification passed. Task 5 used
temporary port 55439 for the live writer check, then stopped TimescaleDB.
Phase 2: 18 generator/runner/fault/config/DB-writer tests, build,
typecheck, lint, and format checks pass. A live TimescaleDB transaction verified
the writer and duplicate insert handling; it rolled back cleanly. No application
performance metrics measured.
Phase 3 Task 1: build and 18 simulator tests pass; lint and format checks pass.
A live simulator run delivered metric and log JSON records to Kafka; consumed
records showed service-name keys and payload `eventId` values.
Phase 3 Task 2: build/typecheck/lint/format; 24 tests pass. Ingestion first
inserted 12 rows/topic; replay inserted 0; SQL confirmed 12 unique keys each.

## 15. Session log (latest first, max 10 entries)

- 2026-12-09 — Phase 3 Task 2: added Zod-validated Kafka consumption and
  100-event/1-second bulk inserts; 24 tests pass and live DB insertion verified.
- 2026-12-09 — Phase 3 Task 1: added KafkaJS simulator producer with per-topic
  tick batches, service keys, and event IDs; build, 18 tests, lint, formatting,
  and live broker delivery verified.
- 2026-12-09 — Resolved simulator DB authentication: local PostgreSQL owned
  host port 5432, so Compose and the host client used conflicting routes.
  Updated the existing role password to match local `.env`, moved both DB port
  settings to 55439, preserved the database volume, and verified host login.
- 2026-12-09 — Phase 2 complete: all simulator tasks verified; 18 tests pass,
  and live ground-truth persistence/idempotency passed in a rolled-back DB test.
- 2026-12-09 — Phase 2 Task 4: added seeded randomness, `--no-faults`,
  configurable fault interval, and idempotent ground-truth inserts; 18 tests pass.
- 2026-12-09 — Phase 2 Task 3: added randomized 1-3 minute faults, metric
  degradation, matching ERROR logs, and payment-to-order cascade; 12 tests pass.
- 2026-12-09 — Phase 2 Task 2: added one-second console runner and validated
  `EVENTS_PER_SEC`; eight tests and repository checks passed.
- 2026-12-08 — Phase 2 Task 1: added typed metric/log generators with Gaussian
  noise and daily seasonality; five tests and repository checks passed.
- 2026-12-08 — Phase 1 complete: full stack, DB schema, Kafka topics, and
  runbook verified, including live Kafka helper connection; host port 5432
  conflict documented.
