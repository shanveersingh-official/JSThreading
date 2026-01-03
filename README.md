# JSThreading (Node.js)

A robust multithreading library for Node.js using the `worker_threads` module.

## Features

- Manages a pool of worker threads for concurrent JavaScript execution.
- Runs JavaScript code strings or files inside workers.
- Promise-based API with task queuing and timeout support.
- Emits events for debugging, task lifecycle, and worker status.
- Graceful shutdown of worker threads.
- Pure Node.js, no external dependencies.

## Installation

Just copy the `JSThreading.js` file into your project.

## Usage

```
const JSThreading = require('JSThreading');

const jsthread = new JSThreading({ poolSize: 4, taskTimeout: 10000, debug: true });

jsthread.on('debug', msg => console.log('[DEBUG]', msg));
jsthread.on('taskComplete', ({ taskId, result, workerId }) => {
  console.log(`Task #${taskId} completed by worker #${workerId}:`, result);
});
jsthread.on('taskError', ({ taskId, error }) => {
  console.error(`Task #${taskId} failed:`, error);
});

// Run JS code strings
(async () => {
  const result = await jsthread.runCode('return 5 * 7;');
  console.log('Result:', result);

  // Run code from external JS file
  // await jsthread.runFile('./script.js');

  await jsthread.shutdown();
})();
```

## API

### `new JSThreading(options)`

- `options.poolSize` (number, default `4`): Number of worker threads.
- `options.taskTimeout` (number, default `10000` ms): Timeout for each task.
- `options.debug` (boolean, default `false`): Enable debug event messages.

### `runCode(code: string): Promise<any>`

Runs the provided JavaScript code string in a worker thread. Returns a Promise resolving with the result or rejecting on error/timeout.

### `runFile(filePath: string): Promise<any>`

Reads a JavaScript file and executes its contents in a worker thread.

### `shutdown(): Promise<void>`

Terminates all workers gracefully.

### Events

- `'debug'`: Debug messages.
- `'taskStart'`: A task started on a worker.
- `'taskComplete'`: Task finished successfully.
- `'taskError'`: Task failed with an error.
- `'taskTimeout'`: Task timed out.
- `'workerError'`: Worker encountered an error.
- `'workerExit'`: Worker thread exited.
- `'workerTerminating'`: Worker is terminating.
- `'workerTerminated'`: Worker has terminated.

## License

Apache License 2.0 — See [LICENSE](LICENSE) for details.

---

Created by Shanveer Singh