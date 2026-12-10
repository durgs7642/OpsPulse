import { resolve } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import { createDbPool } from '@opspulse/shared';
import {
  analyzeIncident,
  buildPrompt,
  createLocalOllamaClient,
  matchesFaultType,
  RcaResultSchema,
} from './rca.js';
import { loadEvidence, saveResult } from './index.js';

interface EvaluationCase {
  ground_truth_id: string;
  fault_type: string;
  incident_id: string | null;
  rca_status: string | null;
  root_cause: string | null;
  confidence: number | null;
  affected_services: string[] | null;
  suggested_fix: string | null;
}

export async function evaluateRca(limit = 20): Promise<{
  requested: number;
  matched: number;
  unmatched: number;
  total: number;
  correct: number;
  accuracy: number;
  examples: Array<{ faultType: string; rootCause: string; correct: boolean }>;
}> {
  const pool = createDbPool();
  const client = await createLocalOllamaClient(
    process.env.LLM_BASE_URL ?? 'http://localhost:11434/v1',
    process.env.LLM_MODEL ?? 'llama3.2:3b',
  );
  try {
    const cases = await pool.query<EvaluationCase>(
      `SELECT gt.ground_truth_id, gt.fault_type, matched.incident_id, matched.rca_status,
        matched.root_cause, matched.confidence, matched.affected_services, matched.suggested_fix
      FROM ground_truth gt
      LEFT JOIN LATERAL (SELECT i.incident_id, i.rca_status, i.root_cause, i.confidence, i.affected_services, i.suggested_fix FROM incidents i WHERE i.service=gt.service
        AND i.start_time <= gt.end_time AND i.end_time >= gt.start_time
        ORDER BY ABS(EXTRACT(EPOCH FROM (i.start_time - gt.start_time))) LIMIT 1) matched ON TRUE
      ORDER BY gt.start_time DESC LIMIT $1`,
      [limit],
    );
    const examples: Array<{
      faultType: string;
      rootCause: string;
      correct: boolean;
    }> = [];
    let unmatched = 0;
    const resultsByIncident = new Map<
      string,
      ReturnType<typeof RcaResultSchema.parse>
    >();
    for (const item of cases.rows) {
      if (!item.incident_id) {
        unmatched += 1;
        continue;
      }
      let result = resultsByIncident.get(item.incident_id);
      if (!result) {
        const stored =
          item.rca_status === 'done'
            ? RcaResultSchema.safeParse({
                root_cause: item.root_cause,
                confidence: item.confidence,
                affected_services: item.affected_services,
                suggested_fix: item.suggested_fix,
              })
            : { success: false as const };
        if (stored.success) {
          result = stored.data;
        } else {
          const evidence = await loadEvidence(pool, item.incident_id);
          result = await analyzeIncident(
            client,
            buildPrompt(evidence),
            Number(process.env.RCA_TIMEOUT_MS ?? 300_000),
          );
          await saveResult(pool, item.incident_id, result);
        }
        resultsByIncident.set(item.incident_id, result);
      }
      examples.push({
        faultType: item.fault_type,
        rootCause: result.root_cause,
        correct: matchesFaultType(result.root_cause, item.fault_type),
      });
    }
    const correct = examples.filter((example) => example.correct).length;
    const report = {
      requested: limit,
      matched: examples.length,
      unmatched,
      total: examples.length,
      correct,
      accuracy: examples.length ? correct / examples.length : 0,
      examples,
    };
    process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
    return report;
  } finally {
    await pool.end();
  }
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  const limit = Number(process.argv[2] ?? 20);
  if (!Number.isInteger(limit) || limit < 1)
    throw new Error('Usage: evaluate.js [positive-case-limit]');
  void evaluateRca(limit).catch((error: unknown) => {
    process.stderr.write(`RCA evaluation failed: ${String(error)}\n`);
    process.exitCode = 1;
  });
}
