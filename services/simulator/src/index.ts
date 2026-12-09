export * from './generators.js';
export * from './faults.js';
export * from './ground-truth.js';
export * from './producer.js';
export * from './random.js';
export * from './runner.js';

import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { startSimulator } from './runner.js';

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === resolve(process.argv[1])
) {
  void startSimulator()
    .then((stop) => {
      process.once('SIGINT', () => {
        void stop()
          .then(() => console.info('Simulator stopped.'))
          .catch((error: unknown) => {
            console.error('Failed to stop the simulator cleanly.', error);
            process.exitCode = 1;
          });
      });
    })
    .catch((error: unknown) => {
      console.error('Failed to start the simulator.', error);
      process.exitCode = 1;
    });
}
