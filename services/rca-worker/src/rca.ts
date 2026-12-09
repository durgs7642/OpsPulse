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
export const SYSTEM_PROMPT = `You are an incident analyst. Use only the evidence in the supplied JSON. Do not assume facts or use outside knowledge. If evidence is weak or does not support a cause, set root_cause to exactly "insufficient data", confidence to a low value, and suggest only a safe diagnostic next step. Return ONLY a JSON object with exactly these fields: root_cause (string), confidence (number from 0 to 1), affected_services (array of service names), suggested_fix (string).`;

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
    try {
      const response = await client.complete(SYSTEM_PROMPT, prompt, timeoutMs);
      process.stdout.write(
        `${JSON.stringify({ component: 'rca-worker', event: 'llm_usage', provider: 'ollama-local', attempt: attempt + 1, inputTokens: response.inputTokens ?? null, outputTokens: response.outputTokens ?? null, estimatedCostUsd: 0 })}\n`,
      );
      const raw = response.text
        .trim()
        .replace(/^```(?:json)?\s*/i, '')
        .replace(/\s*```$/, '');
      const parsed = JSON.parse(raw) as unknown;
      const validated = RcaResultSchema.safeParse(parsed);
      if (validated.success) return validated.data;
      lastError = new Error(
        `LLM JSON failed schema validation: ${validated.error.message}`,
      );
    } catch (error) {
      lastError = error;
    }
  }
  throw new Error('LLM failed to return valid RCA JSON after 3 attempts.', {
    cause: lastError,
  });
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
    latency_spike: ['latency spike', 'high latency', 'latency increase'],
    memory_leak: ['memory leak', 'memory growth', 'memory increase'],
    error_burst: ['error burst', 'error rate', 'errors increased'],
    cascading_failure: [
      'cascading failure',
      'cascade failure',
      'cascading degradation',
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
  new (options: { apiKey: string; baseURL: string }): OpenAiLike;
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
  const api = new sdk.default({ apiKey: 'ollama-local', baseURL });
  return {
    async complete(system, prompt, timeoutMs) {
      const result = await api.chat.completions.create(
        {
          model,
          temperature: 0,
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
