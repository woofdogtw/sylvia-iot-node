'use strict';

const assert = require('assert');

const { propagation, trace, ROOT_CONTEXT } = require('@opentelemetry/api');
const { W3CTraceContextPropagator } = require('@opentelemetry/core');

const gmq = require('general-mq');

const lib = require('../lib');

/** The MQTT shared prefix of managers. */
const SHARED_PREFIX = '$share/sylvia-iot-sdk/';

/**
 * The variant of managers.
 *
 * @typedef {Object} MqVariant
 * @property {function} ApplicationMgr
 * @property {function} NetworkMgr
 * @property {boolean} callback
 */

/**
 * Test resources that are closed after each test.
 */
const state = {
  /** @type {string} `amqp` or `mqtt`. */
  engine: 'amqp',
  /** @type {MqVariant} */
  variant: null,
  /** @type {Map<string, Connection>} */
  connPool: new Map(),
  /** @type {Array} */
  mgrs: [],
  /** @type {?AmqpConnection|?MqttConnection} The broker side connection. */
  brokerConn: null,
  /** @type {Array<AmqpQueue|MqttQueue>} The broker side queues. */
  brokerQueues: [],
};

/**
 * The handler of broker side queues that records messages.
 */
class BrokerRecorder {
  constructor() {
    /** @type {Array<{payload: Buffer, contentType: ?string, headers: Array<Array<string>>}>} */
    this.messages = [];
    this.onMessage = async (_queue, msg) => {
      this.messages.push({
        payload: msg.payload,
        contentType: msg.contentType,
        headers: msg.headers,
      });
      await msg.ack();
    };
  }
}

/**
 * To close managers, connections and broker side queues.
 */
async function afterEachFn() {
  for (const mgr of state.mgrs.splice(0)) {
    await closeMgr(mgr).catch(() => {});
  }
  for (const conn of state.connPool.values()) {
    await conn.conn.close().catch(() => {});
  }
  state.connPool = new Map();
  for (const queue of state.brokerQueues.splice(0)) {
    await queue.close().catch(() => {});
  }
  if (state.brokerConn) {
    await state.brokerConn.close().catch(() => {});
    state.brokerConn = null;
  }
  lib.resetTracing();
  if (state.engine === 'amqp') {
    await lib.removeRabbitmqQueues();
  }
}

/**
 * @param {string} [host]
 * @returns {URL}
 */
function hostUri(host) {
  return new URL(`${state.engine}://${host || 'localhost'}`);
}

/**
 * To create the broker side queue and wait for connected. `recorder` is used for receivers.
 *
 * @param {string} name
 * @param {boolean} isRecv
 * @param {BrokerRecorder} [recorder]
 * @returns {Promise<AmqpQueue|MqttQueue>}
 */
async function newBrokerQueue(name, isRecv, recorder) {
  const isAmqp = state.engine === 'amqp';
  if (!state.brokerConn) {
    state.brokerConn = isAmqp ? new gmq.AmqpConnection() : new gmq.MqttConnection();
    await state.brokerConn.connectAsync(lib.WAIT_TIMEOUT);
  }
  const opts = { name, isRecv, reliable: true, broadcast: false };
  const queue = isAmqp
    ? new gmq.AmqpQueue({ ...opts, prefetch: 1 }, state.brokerConn)
    : new gmq.MqttQueue(opts, state.brokerConn);
  state.brokerQueues.push(queue);
  if (recorder) {
    queue.setMsgHandler(recorder.onMessage);
  }
  await queue.connectAsync(lib.WAIT_TIMEOUT);
  return queue;
}

/**
 * To send a message from the broker side queue with the content type and headers.
 *
 * @param {AmqpQueue|MqttQueue} queue
 * @param {Buffer|Object} payload `Object` is sent with JSON.
 * @param {string} [contentType]
 * @param {Array<Array<string>>} [headers]
 */
async function brokerSend(queue, payload, contentType, headers) {
  const buf = Buffer.isBuffer(payload) ? payload : Buffer.from(JSON.stringify(payload));
  await queue.sendMsg(buf, { contentType, headers });
}

/**
 * To convert the test handler to the handler of the variant. Data handler functions of the test
 * handler are `async (mgr, data)`.
 *
 * @param {Object} handler
 * @param {string[]} dataFns
 * @returns {Object}
 */
function toVariantHandler(handler, dataFns) {
  const result = {
    onStatusChange: (mgr, status) => handler.onStatusChange(mgr, status),
    onError: (mgr, err) => handler.onError(mgr, err),
  };
  for (const name of dataFns) {
    if (state.variant.callback) {
      result[name] = (mgr, data, callback) => {
        handler[name](mgr, data).then(
          () => callback(null),
          (err) => callback(err),
        );
      };
    } else {
      result[name] = (mgr, data) => handler[name](mgr, data);
    }
  }
  return result;
}

/**
 * @param {Object} mgr
 * @param {number} [timeoutMillis]
 * @returns {Promise<void>}
 */
function waitReady(mgr, timeoutMillis) {
  if (!state.variant.callback) {
    return mgr.waitReady(timeoutMillis);
  }
  return new Promise((resolve, reject) => {
    mgr.waitReady(timeoutMillis, (err) => (err ? reject(err) : resolve()));
  });
}

/**
 * @param {Object} mgr
 * @returns {Promise<void>}
 */
function closeMgr(mgr) {
  if (!state.variant.callback) {
    return mgr.close();
  }
  return new Promise((resolve, reject) => mgr.close((err) => (err ? reject(err) : resolve())));
}

/**
 * To call the sending function of the manager and get the error.
 *
 * @param {Object} mgr
 * @param {string} method
 * @param {Object} data
 * @returns {Promise<?Error>}
 */
function send(mgr, method, data) {
  if (!state.variant.callback) {
    try {
      mgr[method](data);
      return Promise.resolve(null);
    } catch (err) {
      return Promise.resolve(err);
    }
  }
  return new Promise((resolve) => mgr[method](data, (err) => resolve(err || null)));
}

/**
 * To send data and assert no error.
 *
 * @param {Object} mgr
 * @param {string} method
 * @param {Object} data
 */
async function sendOk(mgr, method, data) {
  const err = await send(mgr, method, data);
  assert.ifError(err);
}

/**
 * To create a manager with the test connection pool and wait for ready.
 *
 * @param {function} Mgr `ApplicationMgr` or `NetworkMgr` of the variant.
 * @param {Object} opts
 * @param {Object} handler The handler of the variant.
 * @param {boolean} [wait=true]
 * @returns {Promise<Object>}
 */
async function newMgr(Mgr, opts, handler, wait = true) {
  const mgr = new Mgr(state.connPool, hostUri(), opts, handler);
  state.mgrs.push(mgr);
  if (wait) {
    await waitReady(mgr, lib.WAIT_TIMEOUT);
  }
  return mgr;
}

/**
 * The expected number of received data after NACK the first one. MQTT does not redeliver NACK
 * messages.
 *
 * @param {number} count
 * @returns {number}
 */
function expectCountAfterNack(count) {
  return state.engine === 'amqp' ? count : count - 1;
}

/**
 * To get the trace context headers of the span.
 *
 * @param {Span} span
 * @returns {Array<Array<string>>}
 */
function traceHeaders(span) {
  const carrier = {};
  new W3CTraceContextPropagator().inject(trace.setSpan(ROOT_CONTEXT, span), carrier, {
    set: (c, k, v) => (c[k] = v),
  });
  return Object.entries(carrier);
}

/**
 * To get the trace ID from message headers.
 *
 * @param {Array<Array<string>>} headers
 * @returns {?string}
 */
function headerTraceId(headers) {
  const ctx = propagation.extract(ROOT_CONTEXT, Object.fromEntries(headers));
  const spanContext = trace.getSpanContext(ctx);
  return spanContext ? spanContext.traceId : null;
}

/**
 * To get the trace ID of the active span.
 *
 * @returns {?string}
 */
function activeTraceId() {
  const span = trace.getActiveSpan();
  return span ? span.spanContext().traceId : null;
}

module.exports = {
  BrokerRecorder,
  SHARED_PREFIX,
  activeTraceId,
  afterEachFn,
  brokerSend,
  closeMgr,
  expectCountAfterNack,
  headerTraceId,
  hostUri,
  newBrokerQueue,
  newMgr,
  send,
  sendOk,
  state,
  toVariantHandler,
  traceHeaders,
  waitReady,
};
