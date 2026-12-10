import { resolve } from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import { startApi } from './app.js';

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  void startApi()
    .then((app) => {
      const shutdown = (): void => {
        void app.close().catch((error: unknown) => {
          process.stderr.write(`API shutdown failed: ${String(error)}\n`);
          process.exitCode = 1;
        });
      };
      process.once('SIGINT', shutdown);
      process.once('SIGTERM', shutdown);
    })
    .catch((error: unknown) => {
      process.stderr.write(`api failed: ${String(error)}\n`);
      process.exitCode = 1;
    });
}
