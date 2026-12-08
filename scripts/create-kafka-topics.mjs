import { spawnSync } from 'node:child_process';
import process from 'node:process';
import { fileURLToPath, URL } from 'node:url';

const repositoryRoot = fileURLToPath(new URL('../', import.meta.url));

const topics = [
  { name: 'metrics', partitions: 3 },
  { name: 'logs', partitions: 3 },
  { name: 'anomalies', partitions: 1 },
  { name: 'incidents', partitions: 1 },
  { name: 'metrics.dlq', partitions: 1 },
  { name: 'logs.dlq', partitions: 1 },
];

for (const topic of topics) {
  const result = spawnSync(
    'docker',
    [
      'compose',
      'exec',
      '-T',
      'kafka',
      '/opt/kafka/bin/kafka-topics.sh',
      '--bootstrap-server',
      'localhost:9092',
      '--create',
      '--if-not-exists',
      '--topic',
      topic.name,
      '--partitions',
      String(topic.partitions),
      '--replication-factor',
      '1',
    ],
    {
      cwd: repositoryRoot,
      stdio: 'inherit',
    },
  );

  if (result.error) {
    process.stderr.write(
      `Could not create Kafka topic "${topic.name}": ${result.error.message}\n`,
    );
    process.exit(1);
  }

  if (result.status !== 0) {
    process.stderr.write(
      `Could not create Kafka topic "${topic.name}" (Docker Compose exited with ${result.status ?? result.signal}).\n`,
    );
    process.exit(result.status ?? 1);
  }
}
