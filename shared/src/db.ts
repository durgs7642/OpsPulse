import process from 'node:process';
import { Pool } from 'pg';
import type { PoolConfig } from 'pg';

export const createDbPool = (config: PoolConfig = {}): Pool => {
  const connectionString = config.connectionString ?? process.env.DATABASE_URL;

  if (!connectionString?.trim()) {
    throw new Error('DATABASE_URL must be set to create the PostgreSQL pool.');
  }

  const pool = new Pool({ ...config, connectionString });

  pool.on('error', (error: Error) => {
    process.stderr.write(
      `${JSON.stringify({
        level: 'error',
        component: 'postgres',
        message: 'Unexpected error from an idle PostgreSQL client.',
        error: error.message,
      })}\n`,
    );
  });

  return pool;
};
