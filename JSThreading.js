/**
 * JSThreading - A robust multithreading library for Node.js
 * Built on top of Node.js Worker Threads API.
 * Supports thread pool, task queuing, task cancellation, logging, and more.
 * 
 * Author: Shanveer Singh
 * License: Apache License 2.0
 */

const { Worker, isMainThread, parentPort, workerData } = require('worker_threads');
const path = require('path');
const fs = require('fs').promises;
const EventEmitter = require('events');

/**
 * Represents a single worker thread and its state.
 */
class ThreadWorker {
  constructor(worker, id, pool) {
    this.worker = worker;
    this.id = id;
    this.pool = pool;
    this.isBusy = false;

    // Listen for messages from the worker
    this.worker.on('message', this._onMessage.bind(this));
    this.worker.on('error', this._onError.bind(this));
    this.worker.on('exit', this._onExit.bind(this));
  }

  _onMessage(message) {
    const { taskId, result, error } = message;

    if (!this.pool.callbacks.has(taskId)) {
      // No callback waiting for this taskId
      return;
    }

    const { resolve, reject, timeoutId } = this.pool.callbacks.get(taskId);

    clearTimeout(timeoutId);
    this.pool.callbacks.delete(taskId);

    this.isBusy = false;
    this.pool.freeWorkers.push(this);

    if (error) {
      reject(new Error(error));
      this.pool.emit('taskError', { taskId, error, workerId: this.id });
    } else {
      resolve(result);
      this.pool.emit('taskComplete', { taskId, result, workerId: this.id });
    }

    // Attempt to process more tasks
    this.pool._processQueue();
  }

  _onError(err) {
    this.pool.emit('workerError', { workerId: this.id, error: err });
  }

  _onExit(code) {
    this.pool.emit('workerExit', { workerId: this.id, code });

    // Remove this worker from the pool lists
    this.pool.workers = this.pool.workers.filter(w => w !== this);
    this.pool.freeWorkers = this.pool.freeWorkers.filter(w => w !== this);

    // Replace dead worker with a new one
    this.pool._createWorker();
  }

  /**
   * Post a task to the worker thread.
   * @param {number} taskId Unique task id
   * @param {string} code JavaScript code string to run
   */
  postTask(taskId, code) {
    this.isBusy = true;
    this.pool.emit('taskStart', { taskId, workerId: this.id });
    this.worker.postMessage({ taskId, code });
  }

  /**
   * Terminate this worker thread.
   * @returns {Promise<void>}
   */
  async terminate() {
    this.pool.emit('workerTerminating', { workerId: this.id });
    await this.worker.terminate();
    this.pool.emit('workerTerminated', { workerId: this.id });
  }
}

/**
 * Main JSThreading class.
 * Manages a pool of workers to execute JS code concurrently.
 */
class JSThreading extends EventEmitter {
  /**
   * Creates a new JSThreading instance with a pool of worker threads.
   * @param {Object} options Configuration options
   * @param {number} options.poolSize Number of worker threads (default 4)
   * @param {number} options.taskTimeout Timeout per task in ms (default 10000)
   * @param {boolean} options.debug Enable debug logging (default false)
   */
  constructor(options = {}) {
    super();

    if (!isMainThread) {
      throw new Error('JSThreading must be instantiated from the main thread.');
    }

    this.poolSize = options.poolSize || 4;
    this.taskTimeout = options.taskTimeout || 10000;
    this.debug = options.debug || false;

    this.workers = [];
    this.freeWorkers = [];
    this.taskQueue = [];
    this.taskIdCounter = 0;
    this.callbacks = new Map();

    this._initPool();
  }

  /**
   * Initialize the worker pool.
   * Creates worker threads and adds them to the pool.
   */
  _initPool() {
    for (let i = 0; i < this.poolSize; i++) {
      this._createWorker();
    }
  }

  /**
   * Create a new worker thread and add it to the pool.
   */
  _createWorker() {
    const worker = new Worker(__filename, {
      workerData: {
        debug: this.debug,
      },
    });

    const id = this.workers.length + 1;
    const threadWorker = new ThreadWorker(worker, id, this);

    this.workers.push(threadWorker);
    this.freeWorkers.push(threadWorker);

    if (this.debug) {
      this.emit('debug', `Created worker #${id}`);
    }
  }

  /**
   * Submit JavaScript code for execution in the thread pool.
   * @param {string} code JavaScript code string to run in worker thread.
   * @returns {Promise<any>} Resolves with the result of the code execution.
   */
  runCode(code) {
    if (typeof code !== 'string') {
      return Promise.reject(new TypeError('Code must be a string.'));
    }

    return new Promise((resolve, reject) => {
      const taskId = ++this.taskIdCounter;

      if (this.debug) {
        this.emit('debug', `Queueing task #${taskId}`);
      }

      // Setup timeout for the task
      const timeoutId = setTimeout(() => {
        if (this.callbacks.has(taskId)) {
          this.callbacks.delete(taskId);
          reject(new Error(`Task ${taskId} timed out after ${this.taskTimeout}ms`));
          this.emit('taskTimeout', { taskId });
        }
      }, this.taskTimeout);

      this.callbacks.set(taskId, { resolve, reject, timeoutId });
      this.taskQueue.push({ taskId, code });

      this._processQueue();
    });
  }

  /**
   * Submit a JS file path for execution.
   * Loads the file and sends code to worker thread.
   * @param {string} filePath Path to JS file.
   * @returns {Promise<any>} Resolves with result.
   */
  async runFile(filePath) {
    try {
      const fullPath = path.resolve(filePath);
      const code = await fs.readFile(fullPath, 'utf8');
      if (this.debug) {
        this.emit('debug', `Loaded file for task: ${fullPath}`);
      }
      return await this.runCode(code);
    } catch (err) {
      return Promise.reject(err);
    }
  }

  /**
   * Internal method to assign queued tasks to free workers.
   */
  _processQueue() {
    while (this.taskQueue.length > 0 && this.freeWorkers.length > 0) {
      const { taskId, code } = this.taskQueue.shift();
      const worker = this.freeWorkers.shift();
      if (this.debug) {
        this.emit('debug', `Assigning task #${taskId} to worker #${worker.id}`);
      }
      worker.postTask(taskId, code);
    }
  }

  /**
   * Gracefully shutdown the thread pool, terminating all workers.
   * @returns {Promise<void>}
   */
  async shutdown() {
    if (this.debug) {
      this.emit('debug', 'Shutting down all workers...');
    }
    await Promise.all(this.workers.map(w => w.terminate()));
    this.workers = [];
    this.freeWorkers = [];
    if (this.debug) {
      this.emit('debug', 'All workers terminated.');
    }
  }
}

/**
 * Worker thread code executed inside each worker.
 * Listens for tasks, executes code, and posts results back.
 */
if (!isMainThread) {
  const debug = workerData.debug;

  if (debug) {
    parentPort.postMessage({ debug: 'Worker started' });
  }

  parentPort.on('message', async (msg) => {
    const { taskId, code } = msg;
    try {
      // Wrap code in async IIFE to support top-level await
      const result = await eval(`(async () => { ${code} })()`);
      parentPort.postMessage({ taskId, result });
    } catch (err) {
      parentPort.postMessage({ taskId, error: err.message || String(err) });
    }
  });
}

module.exports = JSThreading;