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
| 0     | Setup                            | IN PROGRESS |
| 1     | Infrastructure                   | NOT STARTED |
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

Phase 0, Task 4 complete: added ignore rules and a secret-free environment
template. Waiting for the user's `next` before Task 5 (final setup
verification).

## 6. Next steps

Phase 0 task breakdown:

1. Monorepo folders and npm workspaces — complete.
2. Strict TypeScript, ESLint, Prettier, and package scripts — complete.
3. Shared Zod event schemas and TypeScript types — complete.
4. `.gitignore` and `.env.example` — complete.
5. Verify setup and finalize Phase 0 documentation — pending.

Wait for the user's `next`; execute Task 5 only.

## 7. Repo map

- `AI_README.md` — project brief, decisions, status, and handoff.
- `package.json`, `package-lock.json` — private npm root, workspace scripts,
  and tooling dependencies.
- `tsconfig.json`, `tsconfig.base.json` — strict TypeScript project references
  and shared compiler options.
- `eslint.config.mjs`, `.prettierrc.json` — ESLint flat config and formatting
  rules.
- `.prettierignore` — excludes generated and dependency directories.
- `.gitignore` — excludes dependencies, build output, local env files, and
  model artifacts while retaining `.env.example`.
- `.env.example` — lists placeholder development config values; no secret
  values are included.
- `shared/src/schemas.ts` — Zod event schemas and inferred event types.
- `shared/src/index.ts` — public exports for shared schemas and types.
- `shared/package.json` — Zod dependency and package export map.
- `shared/`, `services/*/` — each Node workspace has a package `tsconfig.json`
  and a placeholder `src/index.ts` so builds work before implementation.
- `services/simulator/`, `services/ingestion/`,
  `services/incident-service/`, `services/rca-worker/`, `services/api/` —
  Node service workspaces.
- `dashboard/` — created and intentionally empty for now.
- `ml-worker/`, `db/`, `tests/`, `docs/` — created; contents pending.

## 8. How to run

From the project root in PowerShell:

```powershell
Copy-Item .env.example .env
npm run build
npm run typecheck
npm run lint
npm run format:check
```

The copied `.env` is local-only and ignored by Git. These commands
validate/build the TypeScript scaffolds; application runtime commands are not
available yet.

## 9. Env vars (names only)

Planned names; confirm exact ownership and defaults when implementing services:

- `NODE_ENV`
- `PORT`
- `KAFKA_BROKERS`
- `DATABASE_URL`
- `ML_MODEL_PATH`
- `LLM_API_KEY`

`.env.example` contains placeholder values only. Keep real secret values in
the local `.env`, which is ignored by Git.

## 10. Kafka topics + message schemas

Required topics: `metrics`, `logs`, `anomalies`, `incidents`,
`metrics.dlq`, `logs.dlq`. Shared Zod schemas currently define payload shapes
for the four event types; DLQ shape is still a proposal.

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

Initial logical design only; migrations and retention policies are not yet
defined:

- `metrics` hypertable: `observed_at` (time), `service`, `metric`, `value`,
  `labels` (JSONB), and source/event identifier.
- `logs` hypertable: `observed_at` (time), `service`, `level`, `message`,
  `trace_id`, and source/event identifier.
- `anomalies`: detection time, observed time, service, metric, value, score,
  method, and related source identifier(s).
- `incidents`: incident ID, opened/updated times, status, severity, services,
  anomaly IDs/context, and RCA result (JSONB).

Finalize keys, indexes, lifecycle, and incident-history normalization before
writing migrations.

## 12. Decisions log

- Use a private npm root with `shared` and `services/*` as npm workspaces;
  keep `dashboard/` empty until its dedicated setup task.
- Use strict TypeScript with NodeNext/ESM and project references so each Node
  workspace compiles independently while the root can build/typecheck all.
- Use ESLint's flat config with typescript-eslint and Prettier for consistent
  linting and formatting; keep scripts at the repository root.
- Keep Zod schemas in `@opspulse/shared` and derive TypeScript types with
  `z.infer` to avoid runtime/type contract drift. Bound CPU/memory and error
  rate according to their units; leave anomaly score unbounded because model
  score scales can differ by detection method.
- Include stable UUIDs on anomalies and incidents so incident `anomalyIds`
  can refer to published anomaly records.
- Ignore local env files, dependencies, build output, and joblib model
  artifacts; keep `.env.example` tracked with safe placeholders only.
- Use the requested service boundaries and flow: Kafka decouples telemetry
  ingestion, detection, incident grouping, and RCA.
- Use TimescaleDB for time-indexed telemetry; keep incident state queryable in
  PostgreSQL.
- Validate API/RCA contracts with Zod; the Python ML worker remains Python and
  does not use FastAPI.
- Combine an interpretable z-score baseline with Isolation Forest, and evaluate
  detection quality rather than presenting the model alone as proof.
- Topic payloads and DB entities in this initial document are proposals, not
  frozen compatibility guarantees.

## 13. Known issues

- Service entrypoints remain placeholders; no application pipeline, test
  suite, or deployment exists yet. The local verification runtime was Node
  22.17.0; the requested Node 20 runtime has not been tested.
- `.env.example` variable ownership and defaults are provisional; confirm
  service-specific configuration as infrastructure is implemented.
- Topic payloads, database details, service configuration, and evaluation
  criteria need validation during their respective phases.

## 14. Results and metrics (for resume)

No application performance results yet. TypeScript build and ESLint passed
after adding schemas; runtime schema smoke checks accepted valid event payloads
and rejected CPU 101. Typecheck/format checks passed in Task 2; rerun as needed
after later setup changes. npm audit reported 0 vulnerabilities at install
time. Record measured application results and reproducible load conditions
here.

## 15. Session log (latest first, max 10 entries)

- 2026-12-06 — Phase 0 Task 4: added ignore rules and placeholder environment
  template. Task 5 is next.
- 2026-12-06 — Phase 0 Task 3: added Zod schemas/types and public package
  exports. Build, lint, and runtime payload smoke checks passed; waiting for
  Task 4.
- 2026-12-06 — Phase 0 Task 2: added strict TS project configs, ESLint,
  Prettier, root scripts, and placeholder TS entrypoints. Build, typecheck,
  lint, and format checks passed; waiting for `next` to start Task 3.
- 2026-12-06 — Phase 0 Task 1: added npm workspace root, service/shared
  manifests, and requested directory skeleton. Phase 0 remains in progress;
  Task 2 was next.
- 2026-12-06 — Created the initial project brief and handoff before setup work.
