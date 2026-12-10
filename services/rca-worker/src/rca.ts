import { z } from 'zod';

export const RcaResultSchema = z
  .object({
    root_cause: z.string().trim().min(1).max(2000),
    confidence: z.number().min(0).max(1),
    affected_services: z
      .array(z.enum(['auth', 'payment', 'order', 'inventory']))
      .max(4),
    suggested_fix: z.string().trim().min(1).max(2000),
  })
  .strict();
export type RcaResult = z.infer<typeof RcaResultSchema>;
export interface LlmClient {
  complete(
    system: string,
    prompt: string,
    timeoutMs: number,
  ): Promise<{ text: string; inputTokens?: number; outputTokens?: number }>;
}
export interface IncidentEvidence {
  incidentId: string;
  service: string;
  severity: string;
  startTime: string;
  endTime: string;
  context: unknown;
  topErrors: Array<{ message: string; count: number }>;
  dependencies: unknown;
  timeline: Array<{
    time: string;
    metric: string;
    value: number;
    score: number;
  }>;
}
export const SYSTEM_PROMPT = `You are an incident analyst. Use only evidence in the supplied JSON; do not add facts or outside knowledge. Identify the best-supported cause or symptom from abnormal metrics, the anomaly timeline, error messages, and dependency status. If a log message directly names a failure, use it as evidence. Do not answer "insufficient data" merely because the exact underlying cause is uncertain: state the observed failure mechanism with appropriately low confidence. Use "insufficient data" only when the evidence contains no meaningful signal. Suggest a safe diagnostic or corrective action supported by the evidence. Return ONLY a JSON object with exactly these fields: root_cause (string), confidence (number from 0 to 1), affected_services (array of service names), suggested_fix (string).`;

export function buildPrompt(evidence: IncidentEvidence): string {
  return `Analyze this incident evidence. The timeline is event-time ordered. Metrics include recent min/max/avg and baseline min/max/avg. Error logs are grouped by exact message and count.\n${JSON.stringify(evidence)}`;
}

export async function analyzeIncident(
  client: LlmClient,
  prompt: string,
  timeoutMs: number,
): Promise<RcaResult> {
  let lastError: unknown;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    let response: Awaited<ReturnType<LlmClient['complete']>>;
    try {
      response = await client.complete(SYSTEM_PROMPT, prompt, timeoutMs);
    } catch (error) {
      // Transport failures and timeouts use the persisted job backoff. Retrying
      // those here would multiply the timeout by three before backoff starts.
      const reason = error instanceof Error ? error.message : String(error);
      throw new Error(
        `LLM request failed on attempt ${attempt + 1}: ${reason}`,
        {
          cause: error,
        },
      );
    }
    process.stdout.write(
      `${JSON.stringify({ component: 'rca-worker', event: 'llm_usage', provider: 'ollama-local', attempt: attempt + 1, inputTokens: response.inputTokens ?? null, outputTokens: response.outputTokens ?? null, estimatedCostUsd: 0 })}\n`,
    );
    const raw = response.text
      .trim()
      .replace(/^```(?:json)?\s*/i, '')
      .replace(/\s*```$/, '');
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw) as unknown;
    } catch (error) {
      lastError = error;
      continue;
    }
    const validated = RcaResultSchema.safeParse(parsed);
    if (validated.success) return validated.data;
    lastError = new Error(
      `LLM JSON failed schema validation: ${validated.error.message}`,
    );
  }
  const reason =
    lastError instanceof Error ? ` Last error: ${lastError.message}` : '';
  throw new Error(
    `LLM failed to return valid RCA JSON after 3 attempts.${reason}`,
    {
      cause: lastError,
    },
  );
}

export function matchesFaultType(
  rootCause: string,
  faultType: string,
): boolean {
  const normalize = (value: string): string =>
    value.toLowerCase().replace(/[_-]+/g, ' ').replace(/\s+/g, ' ').trim();
  const cause = normalize(rootCause);
  const fault = normalize(faultType);
  if (cause === 'insufficient data') return false;
  const aliases: Record<string, string[]> = {
    latency_spike: [
      'latency spike',
      'high latency',
      'latency increase',
      'request timeout',
      'dependency timeout',
    ],
    memory_leak: [
      'memory leak',
      'memory growth',
      'memory increase',
      'rising memory',
      'memory usage increased',
    ],
    error_burst: [
      'error burst',
      'error rate',
      'errors increased',
      'transient error',
      'error increase',
    ],
    cascading_failure: [
      'cascading failure',
      'cascade failure',
      'cascading degradation',
      'payment cascade',
      'dependency cascade',
    ],
  };
  return [fault, ...(aliases[faultType] ?? [])].some((term) =>
    cause.includes(normalize(term)),
  );
}

interface OpenAiLike {
  chat: {
    completions: {
      create(
        args: Record<string, unknown>,
        options: { timeout: number },
      ): Promise<{
        choices: Array<{ message: { content: string | null } }>;
        usage?: { prompt_tokens?: number; completion_tokens?: number };
      }>;
    };
  };
}
interface OpenAiConstructor {
  new (options: {
    apiKey: string;
    baseURL: string;
    maxRetries: number;
  }): OpenAiLike;
}

export async function createLocalOllamaClient(
  baseURL = 'http://localhost:11434/v1',
  model = 'llama3.2:3b',
): Promise<LlmClient> {
  const hostname = new URL(baseURL).hostname;
  if (!['localhost', '127.0.0.1', '::1', 'ollama'].includes(hostname)) {
    throw new Error(
      'LLM_BASE_URL must point to a local Ollama server to prevent paid API use.',
    );
  }
  const moduleName = 'openai';
  const sdk = (await import(moduleName)) as { default: OpenAiConstructor };
  // Keep retries in analyzeIncident so a 3-attempt policy means exactly 3
  // calls. The SDK otherwise adds its own retries, multiplying inference time.
  const api = new sdk.default({
    apiKey: 'ollama-local',
    baseURL,
    maxRetries: 0,
  });
  return {
    async complete(system, prompt, timeoutMs) {
      const result = await api.chat.completions.create(
        {
          model,
          temperature: 0,
          max_tokens: 512,
          response_format: { type: 'json_object' },
          messages: [
            { role: 'system', content: system },
            { role: 'user', content: prompt },
          ],
        },
        { timeout: timeoutMs },
      );
      const choice = result.choices[0];
      if (!choice?.message.content)
        throw new Error('Local LLM returned an empty response.');
      return {
        text: choice.message.content,
        ...(result.usage?.prompt_tokens === undefined
          ? {}
          : { inputTokens: result.usage.prompt_tokens }),
        ...(result.usage?.completion_tokens === undefined
          ? {}
          : { outputTokens: result.usage.completion_tokens }),
      };
    },
  };
}
