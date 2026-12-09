import { randomUUID } from 'node:crypto';
import type { LogEvent, MetricEvent } from '@opspulse/shared';
import { createDbPool } from '@opspulse/shared';
import {
  createSimulatorProducer,
  publishSimulatorEvents,
  type SimulatorProducer,
} from './producer.js';
import {
  generateLogEvent,
  generateMetricEvent,
  type ServiceName,
} from './generators.js';
import {
  applyFaultsToLog,
  applyFaultsToMetric,
  FaultInjector,
  type FaultRecord,
} from './faults.js';
import { persistGroundTruth } from './ground-truth.js';
import {
  createSeededRandom,
  createSeededUuidGenerator,
  type IdGenerator,
  type RandomSource,
} from './random.js';

const TICK_INTERVAL_MS = 1_000;
const DEFAULT_FAULT_FREQUENCY_SECONDS = 120;
const SERVICES = [
  'auth',
  'payment',
  'order',
  'inventory',
] as const satisfies readonly ServiceName[];

export interface SimulatorConfig {
  eventsPerSec: number;
  faultFrequencySeconds: number;
  noFaults: boolean;
  seed?: string;
}

export type SimulatorEvent =
  { topic: 'metrics'; event: MetricEvent } | { topic: 'logs'; event: LogEvent };

export function parseEventsPerSec(value: string | undefined): number {
  if (value === undefined) {
    return 1;
  }

  if (!/^[1-9]\d*$/.test(value)) {
    throw new Error('EVENTS_PER_SEC must be a positive integer.');
  }

  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) {
    throw new Error('EVENTS_PER_SEC must be a positive safe integer.');
  }

  return parsed;
}

function parseFaultFrequencySeconds(value: string | undefined): number {
  if (value === undefined) {
    return DEFAULT_FAULT_FREQUENCY_SECONDS;
  }
  if (!/^[1-9]\d*$/.test(value)) {
    throw new Error('FAULT_FREQUENCY_SECONDS must be a positive integer.');
  }

  const parsed = Number(value);
  if (
    !Number.isSafeInteger(parsed) ||
    !Number.isSafeInteger(Math.ceil(parsed * 1_500))
  ) {
    throw new Error('FAULT_FREQUENCY_SECONDS must be a positive safe integer.');
  }
  return parsed;
}

export function parseSimulatorConfig(
  env: NodeJS.ProcessEnv = process.env,
  args: string[] = process.argv.slice(2),
): SimulatorConfig {
  const unsupportedArgs = args.filter((argument) => argument !== '--no-faults');
  if (unsupportedArgs.length > 0) {
    throw new Error(`Unsupported simulator argument: ${unsupportedArgs[0]}`);
  }

  const seed = env.SIMULATOR_SEED?.trim();
  return {
    eventsPerSec: parseEventsPerSec(env.EVENTS_PER_SEC),
    faultFrequencySeconds: parseFaultFrequencySeconds(
      env.FAULT_FREQUENCY_SECONDS,
    ),
    noFaults: args.includes('--no-faults'),
    ...(seed ? { seed } : {}),
  };
}

export function createSimulationEvents(
  eventsPerSec: number,
  time = new Date(),
  activeFaults: readonly FaultRecord[] = [],
  random: RandomSource = Math.random,
  idGenerator: IdGenerator = randomUUID,
): SimulatorEvent[] {
  if (!Number.isSafeInteger(eventsPerSec) || eventsPerSec < 1) {
    throw new RangeError('eventsPerSec must be a positive safe integer.');
  }

  const events: SimulatorEvent[] = [];
  for (const service of SERVICES) {
    for (let index = 0; index < eventsPerSec; index += 1) {
      const metric: MetricEvent = applyFaultsToMetric(
        generateMetricEvent(service, time, random, idGenerator),
        activeFaults,
        time,
      );
      const log: LogEvent = applyFaultsToLog(
        generateLogEvent(service, time, random, idGenerator),
        activeFaults,
        time,
      );
      events.push({ topic: 'metrics', event: metric });
      events.push({ topic: 'logs', event: log });
    }
  }
  return events;
}

export function runSimulationTick(
  eventsPerSec: number,
  time = new Date(),
  writeLine: (line: string) => void = console.log,
  activeFaults: readonly FaultRecord[] = [],
  random: RandomSource = Math.random,
  idGenerator: IdGenerator = randomUUID,
): void {
  for (const { topic, event } of createSimulationEvents(
    eventsPerSec,
    time,
    activeFaults,
    random,
    idGenerator,
  )) {
    writeLine(
      `${topic === 'metrics' ? 'METRIC' : 'LOG'} ${JSON.stringify(event)}`,
    );
  }
}

export async function startSimulator(
  config = parseSimulatorConfig(),
  producer: SimulatorProducer = createSimulatorProducer(),
): Promise<() => Promise<void>> {
  const random = config.seed ? createSeededRandom(config.seed) : Math.random;
  const idGenerator = config.seed
    ? createSeededUuidGenerator(random)
    : randomUUID;
  const pool = config.noFaults ? undefined : createDbPool();
  const intervalMeanMs = config.faultFrequencySeconds * 1_000;
  const faultInjector = config.noFaults
    ? undefined
    : new FaultInjector({
        random,
        minIntervalMs: Math.max(1_000, Math.floor(intervalMeanMs * 0.5)),
        maxIntervalMs: Math.ceil(intervalMeanMs * 1.5),
      });

  if (pool) {
    try {
      await pool.query('SELECT 1');
    } catch (error) {
      try {
        await pool.end();
      } catch (closeError) {
        console.error(
          'Failed to close the database pool after a connection error.',
          closeError,
        );
      }
      throw new Error('Could not connect to the database for ground truth.', {
        cause: error,
      });
    }
  }

  try {
    await producer.connect();
  } catch (error) {
    try {
      await pool?.end();
    } catch (closeError) {
      console.error(
        'Failed to close the database pool after a Kafka connection error.',
        closeError,
      );
    }
    throw new Error('Could not connect to Kafka.', { cause: error });
  }

  let stopped = false;
  let tickRunning = false;
  const stop = async (): Promise<void> => {
    if (stopped) {
      return;
    }
    stopped = true;
    clearInterval(interval);
    let producerError: unknown;
    try {
      await producer.disconnect();
    } catch (error) {
      producerError = error;
    }
    try {
      await pool?.end();
    } catch (poolError) {
      if (producerError) {
        throw new AggregateError(
          [producerError, poolError],
          'Failed to close simulator resources.',
          { cause: poolError },
        );
      }
      throw new Error('Failed to close the simulator database pool.', {
        cause: poolError,
      });
    }
    if (producerError) {
      throw new Error('Failed to disconnect the simulator Kafka producer.', {
        cause: producerError,
      });
    }
  };

  console.info(
    `Starting simulator: ${config.eventsPerSec} metric and log events per service per second; faults ${config.noFaults ? 'disabled' : `enabled (mean interval ${config.faultFrequencySeconds}s)`}.`,
  );
  const tick = async (): Promise<void> => {
    if (stopped || tickRunning) {
      return;
    }
    tickRunning = true;
    const time = new Date();
    try {
      let activeFaults: readonly FaultRecord[] = [];
      if (faultInjector) {
        const update = faultInjector.advance(time);
        for (const fault of update.started) {
          if (!pool) {
            throw new Error(
              'Database pool is required when fault injection is enabled.',
            );
          }
          await persistGroundTruth(
            (text, values) => pool.query(text, values),
            fault,
          );
          console.info(`FAULT_START ${JSON.stringify(fault)}`);
        }
        for (const fault of update.ended) {
          console.info(`FAULT_END ${JSON.stringify(fault)}`);
        }
        activeFaults = update.active;
      }

      const events = createSimulationEvents(
        config.eventsPerSec,
        time,
        activeFaults,
        random,
        idGenerator,
      );
      for (const { topic, event } of events) {
        console.log(
          `${topic === 'metrics' ? 'METRIC' : 'LOG'} ${JSON.stringify(event)}`,
        );
      }
      await publishSimulatorEvents(producer, events);
    } finally {
      tickRunning = false;
    }
  };

  const interval = setInterval(() => {
    void tick().catch(async (error: unknown) => {
      console.error('Simulator tick failed; stopping.', error);
      process.exitCode = 1;
      try {
        await stop();
      } catch (closeError) {
        console.error(
          'Failed to close the simulator database pool.',
          closeError,
        );
      }
    });
  }, TICK_INTERVAL_MS);

  try {
    await tick();
  } catch (error) {
    try {
      await stop();
    } catch (closeError) {
      console.error('Failed to close the simulator database pool.', closeError);
    }
    throw error;
  }

  return stop;
}
