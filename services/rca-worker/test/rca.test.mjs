import test from 'node:test';
import assert from 'node:assert/strict';
import {
  analyzeIncident,
  buildPrompt,
  createLocalOllamaClient,
  matchesFaultType,
  SYSTEM_PROMPT,
} from '../dist/rca.js';

test('retries invalid JSON/schema output twice and accepts validated JSON', async () => {
  const responses = [
    'not json',
    '{"root_cause":"no evidence"}',
    JSON.stringify({
      root_cause: 'memory leak',
      confidence: 0.8,
      affected_services: ['order'],
      suggested_fix: 'Inspect heap growth.',
    }),
  ];
  const calls = [];
  const mock = {
    async complete(system, prompt, timeoutMs) {
      calls.push({ system, prompt, timeoutMs });
      return { text: responses.shift(), inputTokens: 10, outputTokens: 5 };
    },
  };
  const result = await analyzeIncident(
    mock,
    buildPrompt({ incidentId: 'test', context: { metrics: {} } }),
    5000,
  );
  assert.equal(result.root_cause, 'memory leak');
  assert.equal(calls.length, 3);
  assert.match(calls[0].system, /insufficient data/);
  assert.equal(calls[0].timeoutMs, 5000);
});

test('returns insufficient data responses as valid while matching fault labels conservatively', async () => {
  const mock = {
    async complete() {
      return {
        text: JSON.stringify({
          root_cause: 'insufficient data',
          confidence: 0.1,
          affected_services: [],
          suggested_fix: 'Collect more telemetry.',
        }),
      };
    },
  };
  const result = await analyzeIncident(mock, '{}', 1000);
  assert.equal(result.root_cause, 'insufficient data');
  assert.equal(
    matchesFaultType('A memory leak is indicated.', 'memory_leak'),
    true,
  );
  assert.equal(matchesFaultType('insufficient data', 'memory_leak'), false);
  assert.match(SYSTEM_PROMPT, /ONLY a JSON object/);
});

test('rejects invalid model output after three attempts', async () => {
  let calls = 0;
  const mock = {
    async complete() {
      calls += 1;
      return { text: '{"bad":true}' };
    },
  };
  await assert.rejects(analyzeIncident(mock, '{}', 1000), /after 3 attempts/);
  assert.equal(calls, 3);
});

test('returns a timeout immediately so the job backoff handles it', async () => {
  let calls = 0;
  const mock = {
    async complete() {
      calls += 1;
      throw new Error('request timed out after 120000ms');
    },
  };
  await assert.rejects(
    analyzeIncident(mock, '{}', 120_000),
    /LLM request failed on attempt 1: request timed out after 120000ms/,
  );
  assert.equal(calls, 1);
});

test('blocks non-local endpoints so this worker cannot call a paid API', async () => {
  await assert.rejects(
    createLocalOllamaClient('https://api.openai.com/v1'),
    /local Ollama server/,
  );
});
