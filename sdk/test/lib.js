'use strict';

const assert = require('assert');
const http = require('http');

const { context, propagation, trace } = require('@opentelemetry/api');
const { AsyncLocalStorageContextManager } = require('@opentelemetry/context-async-hooks');
const { W3CTraceContextPropagator } = require('@opentelemetry/core');
const {
  AlwaysOnSampler,
  InMemorySpanExporter,
  SimpleSpanProcessor,
  TracerProvider,
} = require('@opentelemetry/sdk-trace');

/** RabbitMQ management API. */
const RABBITMQ_API = 'http://localhost:15672/api';
const RABBITMQ_AUTH = `Basic ${Buffer.from('guest:guest').toString('base64')}`;
/** The timeout to wait for conditions. */
const WAIT_TIMEOUT = 3000;

/**
 * @param {number} ms
 * @returns {Promise<void>}
 */
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * To wait for the condition every 10 milliseconds.
 *
 * @param {function(): boolean} cond
 * @param {number} [timeoutMillis]
 * @returns {Promise<boolean>} `false` for timeout.
 */
async function waitFor(cond, timeoutMillis = WAIT_TIMEOUT) {
  const end = Date.now() + timeoutMillis;
  for (;;) {
    if (cond()) {
      return true;
    } else if (Date.now() > end) {
      return false;
    }
    await sleep(10);
  }
}

/**
 * To start an HTTP server on a random port.
 *
 * @param {function(http.IncomingMessage, http.ServerResponse)} handler
 * @returns {Promise<{url: string, close: function(): Promise<void>}>}
 */
async function startServer(handler) {
  const server = http.createServer(handler);
  const sockets = new Set();
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    close: () =>
      new Promise((resolve) => {
        for (const socket of sockets) {
          socket.destroy();
        }
        server.close(() => resolve());
      }),
  };
}

/**
 * To set up the global tracer provider, context manager and propagator for testing. Call
 * `resetTracing()` after the test.
 *
 * @returns {{provider: TracerProvider, exporter: InMemorySpanExporter}}
 */
function setupTracing() {
  const exporter = new InMemorySpanExporter();
  const provider = new TracerProvider({
    sampler: new AlwaysOnSampler(),
    spanProcessors: [new SimpleSpanProcessor({ exporter })],
  });
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  trace.setGlobalTracerProvider(provider);
  return { provider, exporter };
}

/**
 * To reset the global tracer provider, context manager and propagator.
 */
function resetTracing() {
  trace.disable();
  context.disable();
  propagation.disable();
}

/**
 * To get the trace ID from the `traceparent` header value.
 *
 * @param {string} traceparent
 * @returns {string}
 */
function traceIdOf(traceparent) {
  return `${traceparent}`.split('-')[1];
}

/**
 * To request the RabbitMQ management API.
 *
 * @param {string} method
 * @param {string} apiPath
 * @param {Object} [body]
 * @returns {Promise<Response>}
 */
async function rabbitmqApi(method, apiPath, body) {
  const headers = { Authorization: RABBITMQ_AUTH };
  if (body) {
    headers['Content-Type'] = 'application/json';
  }
  return await fetch(`${RABBITMQ_API}${apiPath}`, {
    method,
    headers,
    body: body ? JSON.stringify(body) : undefined,
  });
}

/**
 * To create or replace a RabbitMQ queue.
 *
 * @param {string} name
 * @param {Object} body
 */
async function putRabbitmqQueue(name, body) {
  const res = await rabbitmqApi('PUT', `/queues/%2f/${encodeURIComponent(name)}`, body);
  assert.ok(res.status < 300, `PUT queue ${name} status ${res.status}`);
}

/**
 * To remove RabbitMQ queues of tests. Queues of sylvia-iot-core are kept.
 */
async function removeRabbitmqQueues() {
  const res = await rabbitmqApi('GET', '/queues/%2f');
  assert.strictEqual(res.status, 200, `get queues with status ${res.status}`);
  const queues = (await res.json()).filter((q) => /\.code_(application|network)\d*\./.test(q.name));
  for (const q of queues) {
    await rabbitmqApi('DELETE', `/queues/%2f/${encodeURIComponent(q.name)}`);
  }
}

module.exports = {
  WAIT_TIMEOUT,
  putRabbitmqQueue,
  removeRabbitmqQueues,
  resetTracing,
  setupTracing,
  sleep,
  startServer,
  traceIdOf,
  waitFor,
};
