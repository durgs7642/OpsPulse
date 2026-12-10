# OpsPulse

## 1. Project summary

OpsPulse is a resume project for real-time service anomaly detection and root
cause analysis. It simulates service telemetry, detects anomalous metrics,
groups related signals into incidents, and presents validated RCA results.
This file is the project source of truth and session handoff.

## 2. Tech stack

- Node.js 20 for workers and Node.js 22 for the API and test tooling, TypeScript (strict), Fastify, Zod, WebSocket, KafkaJS
- Python 3.11, scikit-learn Isolation Forest, joblib
- Kafka, PostgreSQL + TimescaleDB
- React, Vite, TypeScript, Recharts
- Docker Compose, GitHub Actions, Vitest, pytest
- No FastAPI

## 3. Architecture

Simulator -> Kafka (`metrics`, `logs`) -> Node ingestion -> TimescaleDB.
The TypeScript z-score detector consumes `metrics` and publishes `anomalies`;
the Python Isolation Forest worker also consumes `metrics` and publishes
`anomalies`. The incident service groups anomalies, determines severity, adds
context, and publishes `incidents`.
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
| 3     | Reliable Kafka pipeline          | COMPLETE    |
| 4     | Anomaly detection and evaluation | COMPLETE    |
| 5     | Incident service                 | COMPLETE    |
| 6     | LLM RCA                          | COMPLETE    |
| 7     | API                              | COMPLETE    |
| 8     | Dashboard                        | COMPLETE    |
| 9     | Alerts, load test, CI, deploy    | COMPLETE    |
| 10    | Documentation                    | NOT STARTED |

## 5. Current task

Phases 7-9 are implemented. Phase 9 adds opt-in Slack alerts with persisted
dedupe, a Kafka-to-DB-to-API smoke test, a 70% core coverage gate, GitHub
Actions, a repeatable load-test script, and the EC2 guide. The measured local
run is 183 telemetry events/second at 403.19 ms p95 event-to-insert with zero
consumer lag after the run; see Results and Metrics for scope and limits.
Phase 6 runs locally; its latest 20-request evaluation found 7 matching
incidents, 13 unmatched faults, and 1 correct label (14.3% of matched cases).
This is incomplete data, not a model benchmark.

## 6. Next steps

Phase 10: documentation.

## 7. Repo map

- Root config/docs: `AI_README.md`, npm manifests, TS/ESLint/Prettier, `.gitignore`, `.env.example`, `docker-compose.yml`.
- Infra/scripts: `db/init.sql`, additive SQL migrations, and smoke/load/failure scripts under `scripts/`.
- Detection: `services/anomaly-detector/src/`; `ml-worker/{export_data,features,train,worker,evaluate}.py` and `ml-worker/tests/`.
- Incident grouping/context: `services/incident-service/src/`.
- Shared/contracts: `shared/src/{schemas,db,kafka,index}.ts`; Zod, `pg`, KafkaJS.
- Services: workspaces under `services/`; API routes in `services/api/src/`; ingestion code in `services/ingestion/src/`.
- Simulator: generators, faults, Kafka, ground-truth helpers under `services/simulator/src/`; tests in `services/simulator/test/`.
- Containers: root `.dockerignore`; Node 20 images in simulator/ingestion; Python image in `ml-worker/`.
- Dashboard: `dashboard/` (React/Vite app, typed API client, nginx container).
- Alerts: `services/alert-notifier/` (Kafka consumer, persistent incident dedupe, Slack webhook).
- CI/deploy: `.github/workflows/ci.yml`; `docs/deployment-aws-ec2.md`.

## 8. How to run

From PowerShell at the repo root, create `.env` only if missing, then install, validate, and start infra:

```powershell
if (-not (Test-Path .\.env)) { Copy-Item .env.example .env }
npm ci; npm run build; npm run typecheck; npm run lint; npm run format:check; npm test
docker compose config --quiet; docker compose up -d --wait kafka timescaledb kafka-ui
npm run topics:create; docker compose up -d --build --wait simulator ingestion; docker compose ps
```

Verify DB tables/hypertables and topics:

```powershell
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "\dt"; docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY hypertable_name;"
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "SELECT service, fault_type, start_time, end_time FROM ground_truth ORDER BY start_time DESC LIMIT 10;"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

Use actual DB/user values if overridden. Kafka: `localhost:9092` from host,
`kafka:29092` in containers; DB defaults to 5432 (update `POSTGRES_PORT` and
`DATABASE_URL` if occupied); Kafka UI: `http://localhost:8080`. `docker compose down`
retains named volumes; `.env` is ignored by Git.

Simulator emits `EVENTS_PER_SEC` metric and log events/service/second to Kafka.
Normal mode requires DB and records each fault in `ground_truth`; faults last
1-3 minutes (mean interval set by `FAULT_FREQUENCY_SECONDS`, default 120).
Payment cascades degrade order; `SIMULATOR_SEED` reproduces telemetry IDs.
Use `npm run simulator -- --no-faults` for clean capture without DB access.
Containers use `kafka:29092`/`timescaledb:5432`; ingestion health and metrics
are at `localhost:3001/health` and `/metrics`.

After build/topics, run `npm run anomaly-detector` to consume metrics and
publish anomalies. Z-score defaults: threshold 3, 10 baseline samples.

Slack alerts are opt-in. Set `SLACK_WEBHOOK_URL` in the ignored `.env` file,
then start `docker compose --profile alerts up -d --build alert-notifier`.
High/critical incidents are sent once per incident ID; pending delivery state
is retained in Postgres, and Kafka offsets are committed only after processing.
Do not put a webhook URL in source control or CI logs.

Run the Kafka -> ingestion -> TimescaleDB -> API smoke test after the required
services and topics are ready: `npm run test:e2e`. It publishes unique metric
and log events, waits for persistence and API visibility, then deletes its
test rows. Run `npm run test:coverage` for the configured 70% line coverage
gate across the test-loaded simulator, ingestion, detector, incident logic,
RCA, and alert core modules.

Load-test a running local Compose pipeline with:

```powershell
npm run load-test -- --services=4 --metrics-per-service-per-second=25 --duration-seconds=30
```

The producer emits one metric and one log per sample. `--services` selects 1-4
known services; the rate is per service. The script reports measured Kafka
events/second, p95 event-time-to-DB-insert latency (`inserted_at - time`),
ingestion consumer lag before/after, and sampled peak CPU/memory for Kafka,
TimescaleDB, ingestion, incident service, API, and dashboard containers
(excluding optional LLM/ML workers). It
writes a Markdown result under `load-test-results/`. The added
`db/migrations/001-ingest-timestamps-and-notifications.sql` migration is
required for existing databases; fresh databases get these columns from
`db/init.sql`.

Run `npm run incident-service` to consume anomalies, group same-service events
within 2 minutes, and publish incident updates. Silence closure defaults to 5
minutes and is configurable with `INCIDENT_SILENCE_MINUTES`. Context includes
five-minute metrics and a preceding baseline window, error-log counts, and
dependency health. The transactional outbox and anomaly primary key support
restart-safe incident creation and publication.

### Phase 6: local LLM RCA

The RCA worker consumes `incidents`, loads the database context plus the top
10 error groups and anomaly timeline, and calls a local Ollama model through
the OpenAI SDK compatibility API. It makes no paid API calls. Install Ollama,
then start Kafka/TimescaleDB and the Ollama container:

```powershell
docker compose up -d --wait kafka timescaledb
docker compose --profile rca up -d ollama
docker compose exec ollama ollama pull llama3.2:3b
docker compose up -d --build ingestion incident-service
docker compose --profile rca up -d --build rca-worker
```

The RCA worker validates JSON and retries invalid responses twice. Failed LLM
jobs remain persisted with exponential retry backoff; successful results set
`rca_status='done'`. Set `LLM_MODEL`, `RCA_TIMEOUT_MS`, and `RCA_GROUP_ID` to
adjust local model, timeout, and consumer group. The default local inference
timeout is 300 seconds because CPU inference can take longer for large incident
contexts; malformed JSON/schema responses get two additional attempts, while
timeouts and connection errors go directly to persisted job backoff. The
Ollama port is exposed only on host loopback for the host-side evaluator.
Before measuring RCA, run
`npm run anomaly-detector` and `npm run simulator -- --no-faults` for at least
10 minutes to establish recent metrics and a baseline, then start fault
simulation. `npm run rca-evaluate -- 20` runs RCA for up to 20 recent
ground-truth faults that have a matching incident, reusing completed results
and reporting unmatched faults separately. It prints label-match
accuracy/examples. The initial live result was 0/20; re-evaluate after a
baseline-backed capture.

Python 3.11 setup: `python -m pip install -r ml-worker/requirements.txt`.
Capture 60-120 minutes of clean metrics by running simulator and exporter in
separate terminals, then train and start the worker:

```powershell
npm run simulator -- --no-faults
python ml-worker/export_data.py --duration-minutes 60 --output ml-worker/data/clean_metrics.csv
python ml-worker/train.py --data ml-worker/data/clean_metrics.csv --model ml-worker/models/isolation-forest.joblib --contamination 0.01
docker compose --profile ml up -d --build ml-worker
```

Training and live scoring share `ml-worker/features.py`. Python 3.11 tests:
`docker compose --profile ml run --rm --no-deps --entrypoint python ml-worker -m unittest discover -s tests -v`.

### Phase 4c evaluation

Use a trained Isolation Forest model, then run `npm run anomaly-detector`,
`docker compose --profile ml up -d ml-worker`, and `npm run simulator` in
separate terminals. Record the UTC start and end of the run. Export the inputs
from the project root (PowerShell):

```powershell
New-Item -ItemType Directory -Force ml-worker\data | Out-Null
docker compose exec -T timescaledb psql -U opspulse -d opspulse -c "\copy (SELECT ground_truth_id, service, fault_type, start_time, end_time FROM public.ground_truth ORDER BY start_time) TO STDOUT WITH CSV HEADER" > ml-worker/data/ground_truth.csv
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic anomalies --from-beginning --timeout-ms 30000 > ml-worker/data/anomalies.jsonl
```

Compare using the actual inclusive start and exclusive end of the run (UTC):

```powershell
python ml-worker/evaluate.py --ground-truth ml-worker/data/ground_truth.csv --anomalies ml-worker/data/anomalies.jsonl --start-time 2026-12-09T20:00:00Z --end-time 2026-12-09T21:00:00Z --output ml-worker/data/evaluation.md
```

Replace the example timestamps with the experiment interval. TP is a fault episode detected at least once; FP is an anomaly outside all
matching active faults; FN is an undetected episode. Precision = TP/(TP+FP),
recall = TP/(TP+FN), F1 is their harmonic mean. Delay averages the first
matching `detectedAt` minus fault start; `observedAt` is used for interval
matching. Cascading payment faults also match
`order`; fault intervals are `[start_time, end_time)`. Fault starts and anomaly
times are filtered to `[start,end)`; duplicate anomaly IDs are removed. Higher
precision/F1 and lower delay are favorable; low recall means missed faults.

Run the failure suite after Kafka topics and TimescaleDB are ready:

```powershell
npm run test:ingestion-failures
```

The script tests restart, a 30-second DB outage, duplicates, and invalid-event
DLQ handling with SQL checks. It uses an isolated consumer group, verifies DLQ
headers, and restores prior simulator and ingestion states.

### Phase 7: Fastify API

Start the API with Kafka and TimescaleDB:

```powershell
docker compose up -d --build api
docker compose ps api
Invoke-RestMethod http://localhost:3000/health
npm run test:api
```

Swagger UI is at `http://localhost:3000/docs`; OpenAPI JSON is at
`/docs/json`. CORS allows `CORS_ORIGINS` (default `http://localhost:5173`),
and requests are rate-limited per client IP. The API image uses Node 22 to
match the Fastify Swagger/static dependency engines.

Endpoints: `/services` returns service health and dependency edges; `/metrics`
uses Timescale `time_bucket` (1m, 5m, 15m, or 1h buckets) and accepts optional
`service`, `from`, and `to` filters; `/incidents` supports `status`, `severity`,
`service`, `page`, and `limit` (maximum 100); `/incidents/:id` includes context,
RCA, and up to 100 logs; `POST /incidents/:id/analyze` persists/restarts an RCA
job for the worker; `PATCH /incidents/:id` accepts `acknowledged` or `resolved`.
`/ws/live` validates Kafka `metrics` and `incidents` events and broadcasts
`{type:"metric",data:...}` or `{type:"incident",data:...}`. Vitest integration
tests use Fastify injection and cover the WebSocket hub.

### Phase 8: dashboard

Start the API and dashboard (the dashboard image builds the Vite app and serves
it through nginx):

```powershell
docker compose up -d --build --wait api dashboard simulator ingestion incident-service
Invoke-WebRequest http://localhost:5173/
Invoke-RestMethod http://localhost:5173/api/health
npm run build
npm run test:api
```

Open `http://localhost:5173/`. The live page plots latency, CPU, and error
rate per service, marks detected anomaly buckets in red, streams metrics and
incident notifications over `/ws/live`, and polls the API while disconnected.
The simulator and ingestion service keep charts populated; run
`npm run anomaly-detector` in a separate terminal to publish anomaly markers.
The incidents page filters and sorts paginated incidents. Incident detail shows
the event window, metric chart, logs, RCA, and controls to queue analysis or
change status. For local Vite development, run `npm run dev --workspace
@opspulse/dashboard`; Vite proxies API and WebSocket traffic to port 3000.
`DASHBOARD_PORT` (default 5173) configures the Compose host port.

For a single-instance AWS demo deployment, use the security group, secrets,
restart-policy, migration, and update guidance in
[`docs/deployment-aws-ec2.md`](docs/deployment-aws-ec2.md). A `t3.medium` is a
small demo target; the guide keeps model inference/training and sustained load
off that host by default.

## 9. Env vars (names only)

Environment variable names:

- App: `NODE_ENV`, `PORT`, `API_PORT`, `CORS_ORIGINS`, `KAFKA_BROKERS`, `DATABASE_URL`, `ML_MODEL_PATH`,
  `LLM_BASE_URL`, `LLM_MODEL`, `RCA_TIMEOUT_MS`, `RCA_GROUP_ID`,
  `INGESTION_GROUP_ID`, `INGESTION_PORT`,
  `ANOMALY_DETECTOR_GROUP_ID`, `ZSCORE_THRESHOLD`, `ZSCORE_MIN_SAMPLES`,
  `INCIDENT_GROUP_ID`, `INCIDENT_SILENCE_MINUTES`, `DASHBOARD_PORT`,
  `ML_WORKER_GROUP_ID`, `ML_CONTAMINATION`, `EVENTS_PER_SEC`,
  `FAULT_FREQUENCY_SECONDS`, `SIMULATOR_SEED`, `ALERT_GROUP_ID`,
  `SLACK_WEBHOOK_URL`, `SLACK_TIMEOUT_MS`.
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
- `anomalies` (`AnomalyEvent`): `{ schemaVersion: 1, anomalyId, detectedAt, service, metric, observedAt, value, score, detector }` (`zscore` or `iforest`)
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

- Use private npm workspaces, strict NodeNext project references, ESLint, and
  Prettier; derive TypeScript contracts from shared Zod schemas.
- Bound telemetry by units; use UUID links and Timescale keys `(time,event_id)`
  for idempotent inserts. Index service/time and incident query fields.
- Create Kafka topics idempotently (RF=1, three telemetry partitions, one for
  derived/DLQ); key events by service where applicable.
- Ingestion validates by topic, inserts batches of 100 or 1 second, and uses
  composite keys for idempotency. Disable auto-commit; commit contiguous
  partition offsets only after DB transaction success or DLQ publication.
  Retry DB failures indefinitely with 250 ms-5 s exponential full jitter and
  heartbeat between retries; retain the original DLQ payload and add error headers.
- Build DB/Kafka clients from env vars and fail fast on missing config; services
  own their lifecycle. Node HTTP serves health/JSON metrics; health probes DB.
- Use 60-second windows per service/metric for z-score and shared ML features.
  Require 10 baseline samples; publish before offset commit. Standardize ML
  features and store contamination/threshold metadata beside the model.
- Evaluate detectors over explicit UTC intervals; measure fault-episode recall,
  unmatched-alert false positives, and event-time delay.
- Group incidents by service and two-minute event-time gaps; persist anomaly
  deduplication, incident context, and Kafka publication outbox transactionally.
- Build simulator/ingestion as Node 20 multi-stage images; exclude local env,
  dependencies, generated output, and model files from Docker contexts.
- Generate schema-valid telemetry with Gaussian noise, UTC daily seasonality,
  injectable randomness, and dependency-free Node tests. `EVENTS_PER_SEC`
  configures metric/log rates; use Node `--env-file` for local config.
- Sample fault intervals/durations uniformly from 1-3 minutes. Memory faults
  ramp by 35 percentage points; payment cascades degrade order and emit ERROR
  evidence. Seed telemetry/fault choices, but keep fault IDs unique; no-fault
  mode skips scheduling/DB, and ground-truth writes are idempotent.
- Kafka decouples ingestion, detection, grouping, and RCA; ML combines z-score
  and Isolation Forest. Python worker uses no FastAPI. Keep secrets out of Git.

## 13. Known issues

- PostgreSQL 5432 may conflict; Node 20 is untested.
- Dashboard build reports a 709 kB JavaScript chunk (208 kB gzip); it is a
  performance warning only. The local database currently has no metrics in
  the latest six-hour chart window until the simulator is running.
- Docker init SQL runs only for fresh data directories; later changes need migrations.
- Kafka 3.9 warns on dotted `.dlq` metrics; topics still create. Metrics are process-local.
- `.env.example` defaults are provisional; confirm per-service config as phases proceed.
- No real clean-data training/evaluation run or real precision/recall/F1/false-alert/delay measurements yet.
- First live RCA evaluation: 0/20; inspected incident contexts lacked a recent
  baseline. Prompt was updated, but revised-prompt accuracy is not measured yet.

## 14. Results and metrics (for resume)

### Phase 9 load baseline

Measured 2026-12-10 on local Windows Docker Desktop, not on an EC2 instance.
Custom Kafka producer, four supported services, target 25 metric samples per
service/second for 30 seconds; each metric has one corresponding log.

| Services | Metrics inserted | Total metric + log events | Measured events/second | p95 event-to-DB-insert | Consumer lag before -> after | Peak CPU sum across six pipeline containers | Peak memory across six pipeline containers |
| -------: | ---------------: | ------------------------: | ---------------------: | ---------------------: | ---------------------------: | ------------------------------------------: | -----------------------------------------: |
|        4 |            2,860 |                     5,720 |                 183.00 |              403.19 ms |                       0 -> 0 |                                     229.73% |                                  911.3 MiB |

The run lasted 31.26 seconds including producer flush. CPU is the sum of
container CPU percentages (not host-normalized CPU); memory is the sum of
sampled container usage. The load-test rows were deleted after collection.
Full run output: [`load-test-results/8534885d-b25e-477b-bf9e-938441313b7c.md`](load-test-results/8534885d-b25e-477b-bf9e-938441313b7c.md).
Focused tested core modules report 86.45% lines, 81.84% branches, and 91.11%
functions with the 70% line-coverage gate enabled. The end-to-end smoke test
passed against the local Kafka, TimescaleDB, and API containers. These are
local demo measurements, not an EC2 capacity guarantee.

Node 22.17 checks pass (Node 20
untested); install audit: 0 vulnerabilities. Phases 1-2 verified; Phase 3
restart/DB outage/duplicate tests pass (12 rows/topic with replay inserting 0;
164 consumed, 159 inserted, 40 batches; 80 metrics/logs survived restart, 10
each survived 30s DB outage). Phase 4a: 37 tests and live z-score anomaly;
Phase 4b: Python 3.11 image and 8 tests pass. Phase 4c: evaluator tests cover
faults, cascade, false alerts, delay, validation and replay dedup. Real capture
and detector metrics remain pending.

## 15. Session log (latest first, max 10 entries)

- 2026-12-10 - Phase 9: persistent Slack dedupe, load and E2E scripts, 86.45% focused core coverage, CI, EC2 guide; 48 Node + 6 API tests pass and all 8 Compose images build.
- 2026-12-10 — Phase 8 dashboard: React/Vite live charts, incident list/detail and RCA actions, typed API client, nginx/Compose entry; build passed, 44 Node + 6 API tests passed, containers healthy, dashboard/API/SPA HTTP checks returned 200.
- 2026-12-10 — Phase 7 API: Fastify/Zod routes, Timescale downsampling, incident/RCA actions, Kafka WebSocket feed, OpenAPI, CORS/rate limits; 6 Vitest tests and Docker HTTP checks pass.
- 2026-12-10 — Phase 6 RCA debug: traced 30-second cancellations, set 300-second default, routed transport failures to persisted backoff, and disabled duplicate SDK retries; 44 tests pass, Docker worker runs, evaluation 1/7 matched with 13 unmatched.
- 2026-12-09 — Phase 5: incident grouping, severity, context, outbox, container, and tests.
- 2026-12-09 — Phase 4c: evaluator and 8 new tests; no real capture yet.
- 2026-12-09 — Phase 4b: ML exporter, shared features, training and worker; 8 tests pass.
- 2026-12-09 — Phase 4a: rolling z-score; 37 tests and live Kafka smoke pass.
