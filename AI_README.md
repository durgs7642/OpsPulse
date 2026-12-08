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
| 2     | Simulator                        | NOT STARTED |
| 3     | Reliable Kafka pipeline          | NOT STARTED |
| 4     | Anomaly detection and evaluation | NOT STARTED |
| 5     | Incident service                 | NOT STARTED |
| 6     | LLM RCA                          | NOT STARTED |
| 7     | API                              | NOT STARTED |
| 8     | Dashboard                        | NOT STARTED |
| 9     | Alerts, load test, CI, deploy    | NOT STARTED |
| 10    | Documentation                    | NOT STARTED |

## 5. Current task

Phase 1 complete: local Docker infrastructure, TimescaleDB schema, Kafka
topics, shared database/Kafka helpers, and runbook have been verified. Waiting
for the user's `next` before starting Phase 2.

## 6. Next steps

Phase 0 complete: monorepo, TypeScript/tooling, shared Zod contracts,
environment files, and verification. Phase 1 complete: Compose infra, DB
schema, Kafka topics, shared DB/Kafka helpers, runbook, and full-stack checks.

On the user's `next`, list up to five Phase 2 tasks, execute Task 1 only, then
wait for confirmation.

## 7. Repo map

- Root: `AI_README.md`, npm manifests/scripts, TS configs, ESLint/Prettier,
  `.gitignore`, `.env.example`.
- Infra: `docker-compose.yml`; `db/init.sql`; `scripts/create-kafka-topics.mjs`.
- Shared: `shared/src/{schemas,db,kafka,index}.ts`; Zod, `pg`, KafkaJS exports.
- Node workspaces: `shared/` and `services/{simulator,ingestion,incident-service,rca-worker,api}/` (`src/index.ts` placeholders).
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
docker compose config --quiet
docker compose up -d --wait
docker compose ps
npm run topics:create
```

Verify database initialization and Kafka topics:

```powershell
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "\dt"
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY hypertable_name;"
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

## 9. Env vars (names only)

Planned names; confirm ownership/defaults when implementing services:

- App: `NODE_ENV`, `PORT`, `KAFKA_BROKERS`, `DATABASE_URL`, `ML_MODEL_PATH`,
  `LLM_API_KEY`.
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
- Build the DB pool from `DATABASE_URL` and KafkaJS client from
  comma-separated `KAFKA_BROKERS`; fail fast on missing config and leave
  connect/disconnect lifecycle to each service.
- Kafka decouples ingestion, detection, grouping, and RCA; Timescale stores
  telemetry and PostgreSQL stores incidents. ML combines z-score and Isolation
  Forest and must be evaluated; Python worker uses no FastAPI.
- Topic/DB contracts are initial proposals. Keep secrets out of source control;
  ignore local env, dependencies, build output, and model artifacts.

## 13. Known issues

- Service entrypoints remain placeholders; no application pipeline, test
  suite, or deployment exists yet. The local verification runtime was Node
  22.17.0; the requested Node 20 runtime has not been tested.
- Docker's init script runs only for a fresh data directory; later schema
  changes need migrations. The SQL was runtime-tested in a disposable
  TimescaleDB container, not the persistent Compose service.
- Kafka 3.9 emits informational metric-name collision warnings for the
  required dotted `.dlq` topic names; topic creation succeeds.
- Shared DB/Kafka factories are implemented but have not yet been wired into
  application services or tested through long-lived service lifecycles.
- A PostgreSQL process already listens on host port 5432 in this environment;
  host clients using `localhost:5432` reached a server that rejected the
  Compose credentials. Set `POSTGRES_PORT` and the matching `DATABASE_URL`
  port to an available host port for local Node clients.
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
process owns port 5432; in-container DB verification passed. Stack remains
running. No application performance metrics measured.

## 15. Session log (latest first, max 10 entries)

- 2026-12-08 — Phase 1 complete: full stack, DB schema, Kafka topics, and
  runbook verified, including live Kafka helper connection; host port 5432
  conflict documented.
- 2026-12-08 — Task 4: added shared PostgreSQL pool and KafkaJS factories;
  configuration checks passed.
- 2026-12-08 — Task 3: added repeat-safe topic script and corrected Kafka
  healthcheck CLI path; live topic/partition checks passed.
- 2026-12-08 — Task 2: added TimescaleDB tables, hypertables, constraints,
  indexes, and Compose initialization mount.
- 2026-12-06 — Task 1: added Kafka KRaft, TimescaleDB, Kafka UI, env settings,
  and healthchecks.
- 2026-12-06 — Phase 0 complete: monorepo, tooling, shared schemas, ignore/env
  files; build, lint, typecheck, formatting, and schema smoke checks passed.
- 2026-12-06 — Created the initial project brief and handoff.
