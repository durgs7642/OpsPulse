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
| 7     | API                              | NOT STARTED |
| 8     | Dashboard                        | NOT STARTED |
| 9     | Alerts, load test, CI, deploy    | NOT STARTED |
| 10    | Documentation                    | NOT STARTED |

## 5. Current task

Phase 6 is implemented and verified with mocked tests and a successful Docker
build. Live RCA accuracy still needs measurement against captured ground truth;
do not treat mock-test fixtures as measured RCA accuracy.

## 6. Next steps

Phase 7: build the API that exposes incidents and validated RCA results.

## 7. Repo map

- Root config/docs: `AI_README.md`, npm manifests, TS/ESLint/Prettier, `.gitignore`, `.env.example`, `docker-compose.yml`.
- Infra/scripts: `db/init.sql`; Kafka topic and ingestion failure scripts under `scripts/`.
- Detection: `services/anomaly-detector/src/`; `ml-worker/{export_data,features,train,worker,evaluate}.py` and `ml-worker/tests/`.
- Incident grouping/context: `services/incident-service/src/`.
- Shared/contracts: `shared/src/{schemas,db,kafka,index}.ts`; Zod, `pg`, KafkaJS.
- Services: workspaces under `services/`; ingestion code in `services/ingestion/src/`.
- Simulator: generators, faults, Kafka, ground-truth helpers under `services/simulator/src/`; tests in `services/simulator/test/`.
- Containers: root `.dockerignore`; Node 20 images in simulator/ingestion; Python image in `ml-worker/`.
- Other: `dashboard/` (empty); `tests/`, `docs/`.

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
docker compose up -d --build incident-service
docker compose --profile rca up -d --build rca-worker
```

The RCA worker validates JSON and retries invalid responses twice. Failed LLM
jobs remain persisted with exponential retry backoff; successful results set
`rca_status='done'`. Set `LLM_MODEL`, `RCA_TIMEOUT_MS`, and `RCA_GROUP_ID` to
adjust local model, timeout, and consumer group. `npm run rca-evaluate -- 20`
runs RCA against up to 20 recent ground-truth faults with matching incidents
and prints label-match accuracy and examples. Evaluation accuracy has not yet
been measured against a completed live run.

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

## 9. Env vars (names only)

Environment variable names:

- App: `NODE_ENV`, `PORT`, `KAFKA_BROKERS`, `DATABASE_URL`, `ML_MODEL_PATH`,
  `LLM_BASE_URL`, `LLM_MODEL`, `RCA_TIMEOUT_MS`, `RCA_GROUP_ID`,
  `INGESTION_GROUP_ID`, `INGESTION_PORT`,
  `ANOMALY_DETECTOR_GROUP_ID`, `ZSCORE_THRESHOLD`, `ZSCORE_MIN_SAMPLES`,
  `INCIDENT_GROUP_ID`, `INCIDENT_SILENCE_MINUTES`,
  `ML_WORKER_GROUP_ID`, `ML_CONTAMINATION`, `EVENTS_PER_SEC`,
  `FAULT_FREQUENCY_SECONDS`, `SIMULATOR_SEED`.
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

- Incident/RCA/API/dashboard and deployment remain; PostgreSQL 5432 may conflict; Node 20 is untested.
- Docker init SQL runs only for fresh data directories; later changes need migrations.
- Kafka 3.9 warns on dotted `.dlq` metrics; topics still create. Metrics are process-local.
- `.env.example` defaults are provisional; confirm per-service config as phases proceed.
- No real clean-data training/evaluation run or real precision/recall/F1/false-alert/delay measurements yet.
- Live RCA evaluation accuracy remains unmeasured until a ground-truth run is captured.

## 14. Results and metrics (for resume)

No application performance results yet. Node 22.17 checks pass (Node 20
untested); install audit: 0 vulnerabilities. Phases 1-2 verified; Phase 3
restart/DB outage/duplicate tests pass (12 rows/topic with replay inserting 0;
164 consumed, 159 inserted, 40 batches; 80 metrics/logs survived restart, 10
each survived 30s DB outage). Phase 4a: 37 tests and live z-score anomaly;
Phase 4b: Python 3.11 image and 8 tests pass. Phase 4c: evaluator tests cover
faults, cascade, false alerts, delay, validation and replay dedup. Real capture
and detector metrics remain pending.

## 15. Session log (latest first, max 10 entries)

- 2026-12-09 — Phase 6: local Ollama RCA worker, persisted retries, evaluator, 4 mocked tests; image build passes.
- 2026-12-09 — Phase 5: incident grouping, severity, context, outbox, container, and tests.
- 2026-12-09 — Phase 4c: evaluator and 8 new tests; no real capture yet.
- 2026-12-09 — Phase 4b: ML exporter, shared features, training and worker; 8 tests pass.
- 2026-12-09 — Phase 4a: rolling z-score; 37 tests and live Kafka smoke pass.
- 2026-12-09 — Phase 3 Task 6: failure test suite and SQL assertions pass.
- 2026-12-09 — Phase 3 Task 5: Node images and live Compose smoke pass.
- 2026-12-09 — Phase 3 Task 4: health/metrics; 32 tests and DB health pass.
- 2026-12-09 — Phase 3 Task 3: DLQ, retries, manual commits; 29 tests pass.
- 2026-12-09 — Phase 3 Tasks 1-2: producer/validation/batching; 24 tests pass.
