'use strict';

const assert = require('assert');

const gmq = require('..');
const { GmqError } = gmq;
const { Errors, Events, Status } = require('../lib/constants');
const { randomString } = require('../lib/lib');

const lib = require('./lib');

/**
 * @typedef {Object} Engine
 * @property {AmqpConnection|MqttConnection} Connection
 * @property {AmqpQueue|MqttQueue} Queue
 */

/** Queues to close after each test. */
const queues = [];
/** Connections to close after each test. */
const conns = [];
/** MQTT client IDs of persistent sessions to clean after each test. */
const sessions = [];
/** TCP proxies to stop after each test. */
const proxies = [];
/** Client IDs of MQTT connections. */
const clientIds = new WeakMap();

/**
 * The message handler that acknowledges (or negatively acknowledges) and records messages.
 */
class TestRecvMsgHandler {
  constructor() {
    /** @type {string[]} */
    this.messages = [];
    /** @type {string[]} */
    this.nacks = [];
    /** @type {Error[]} */
    this.errors = [];
    /** @type {boolean} */
    this.useNack = false;
    this.onMessage = this.onMessage.bind(this);
  }

  /**
   * The handler for `queue.setMsgHandler()`. This uses `queue.ack()` and `queue.nack()` to test
   * the aliases.
   *
   * @param {AmqpQueue|MqttQueue} queue
   * @param {AmqpMessage|MqttMessage} msg
   */
  async onMessage(queue, msg) {
    try {
      if (this.useNack) {
        await queue.nack(msg);
        this.nacks.push(msg.payload.toString());
      } else {
        await queue.ack(msg);
        this.messages.push(msg.payload.toString());
      }
    } catch (err) {
      this.errors.push(err);
    }
  }
}

/**
 * The message handler that holds messages without acknowledging.
 */
class TestHoldMsgHandler {
  constructor() {
    /** @type {Array<AmqpMessage|MqttMessage>} */
    this.messages = [];
    this.onMessage = (_queue, msg) => void this.messages.push(msg);
  }

  /**
   * To take held messages.
   *
   * @returns {Array<AmqpMessage|MqttMessage>}
   */
  take() {
    return this.messages.splice(0);
  }
}

/**
 * The message handler that records contents and acknowledges with `msg.ack()`.
 */
class TestContentHandler {
  constructor() {
    /** @type {Array<{payload: string, contentType: ?string, headers: Array<Array<string>>}>} */
    this.contents = [];
    this.onMessage = async (_queue, msg) => {
      this.contents.push({
        payload: msg.payload.toString(),
        contentType: msg.contentType,
        headers: msg.headers,
      });
      await msg.ack();
    };
  }
}

/**
 * To close queues and connections, and clean MQTT persistent sessions.
 */
async function afterEach() {
  let withErr = null;
  for (;;) {
    const queue = queues.pop();
    if (!queue) {
      break;
    }
    await queue.close().catch((err) => (withErr = err));
  }
  for (;;) {
    const conn = conns.pop();
    if (!conn) {
      break;
    }
    await conn.close().catch((err) => (withErr = err));
  }
  for (const proxy of proxies.splice(0)) {
    if (proxy) {
      proxy.stop();
    }
  }
  for (;;) {
    const clientId = sessions.pop();
    if (!clientId) {
      break;
    }
    // Connecting with a clean session discards the persistent session.
    const conn = new gmq.MqttConnection({ clientId });
    await conn
      .connectAsync(3000)
      .then(() => conn.close())
      .catch((err) => (withErr = err));
  }
  assert.ok(!withErr, withErr);
}

/**
 * To create a connection that will be closed after the test.
 *
 * @param {Engine} engine
 * @param {Object} [opts]
 * @returns {AmqpConnection|MqttConnection}
 */
function newConn(engine, opts) {
  const conn = new engine.Connection(opts);
  conns.push(conn);
  return conn;
}

/**
 * To create a queue that will be closed after the test.
 *
 * @param {Engine} engine
 * @param {Object} opts
 * @param {AmqpConnection|MqttConnection} conn
 * @returns {AmqpQueue|MqttQueue}
 */
function newQueue(engine, opts, conn) {
  const queue = new engine.Queue(opts, conn);
  queues.push(queue);
  return queue;
}

/**
 * To create an MQTT connection with a unique client ID that will be closed after the test.
 *
 * @param {string} prefix
 * @param {Object} [opts]
 * @returns {MqttConnection}
 */
function newMqttConn(prefix, opts) {
  const clientId = `${prefix}-${randomString(8)}`;
  if (opts && opts.cleanSession === false) {
    sessions.push(clientId);
  }
  const conn = newConn(gmq.mqtt, { ...opts, clientId });
  clientIds.set(conn, clientId);
  return conn;
}

/**
 * @param {AmqpQueue|MqttQueue|AmqpConnection|MqttConnection} target
 * @param {number} [timeoutMillis=3000]
 */
async function waitConnected(target, timeoutMillis = 3000) {
  const ok = await lib.waitFor(() => target.status() === Status.Connected, timeoutMillis);
  assert.ok(ok, `${target.name ? `queue ${target.name()}` : 'connection'} not connected`);
}

/**
 * To assert that the promise rejects with the `GmqError` code.
 *
 * @param {Promise} promise
 * @param {string} code
 * @param {string} [desc]
 */
async function assertGmqError(promise, code, desc) {
  await assert.rejects(promise, (err) => {
    assert.ok(err instanceof GmqError, `${desc || ''} ${err}`);
    assert.strictEqual(err.code, code, desc);
    return true;
  });
}

/**
 * To create a connected receiver queue for testing connections.
 *
 * @param {Engine} engine
 * @param {Object} [opts]
 * @returns {Promise<{conn: AmqpConnection|MqttConnection, queue: AmqpQueue|MqttQueue}>}
 */
async function createConnRsc(engine, opts) {
  const conn = newConn(engine);
  const queue = newQueue(
    engine,
    { name: 'name', isRecv: true, reliable: false, broadcast: false, prefetch: 1, ...opts },
    conn,
  );
  queue.setMsgHandler((_queue, msg) => msg.ack());
  conn.connect();
  queue.connect();
  await waitConnected(queue);
  return { conn, queue };
}

/**
 * To create connected connections/queues for testing messages. The first queue is the sender.
 * AMQP queues share one connection and MQTT queues use their own connections.
 *
 * @param {Engine} engine
 * @param {Object} opts
 * @param {number} receiverCount
 * @param {Object} [recvConnOpts] Options of MQTT receiver connections.
 * @returns {Promise<{conns: Array, queues: Array, handlers: TestRecvMsgHandler[]}>}
 */
async function createMsgRsc(engine, opts, receiverCount, recvConnOpts) {
  const rsc = { conns: [], queues: [], handlers: [] };
  const amqpConn = engine === gmq.amqp ? newConn(engine) : null;
  if (amqpConn) {
    rsc.conns.push(amqpConn);
  }
  const getConn = (prefix) => {
    if (amqpConn) {
      return amqpConn;
    }
    // Reliable receivers use persistent sessions to receive messages after reconnecting.
    const isRecv = prefix === 'receiver';
    const connOpts = isRecv ? { ...recvConnOpts } : {};
    if (isRecv && opts.reliable) {
      connOpts.cleanSession = false;
    }
    const conn = newMqttConn(prefix, connOpts);
    rsc.conns.push(conn);
    return conn;
  };

  rsc.queues.push(newQueue(engine, { ...opts, isRecv: false }, getConn('sender')));
  for (let i = 0; i < receiverCount; i++) {
    const queue = newQueue(engine, { prefetch: 1, ...opts, isRecv: true }, getConn('receiver'));
    const handler = new TestRecvMsgHandler();
    queue.setMsgHandler(handler.onMessage);
    rsc.queues.push(queue);
    rsc.handlers.push(handler);
  }
  for (const conn of rsc.conns) {
    conn.connect();
  }
  for (const queue of rsc.queues) {
    queue.connect();
  }
  for (const queue of rsc.queues) {
    await waitConnected(queue);
  }
  return rsc;
}

/**
 * To wait for the condition and assert with the description.
 *
 * @param {function(): boolean} cond
 * @param {string|function(): string} desc
 * @param {number} [timeoutMillis=1500]
 */
async function expectWithin(cond, desc, timeoutMillis = 1500) {
  const ok = await lib.waitFor(cond, timeoutMillis);
  assert.ok(ok, typeof desc === 'function' ? desc() : desc);
}

/**
 * Test default options.
 *
 * @param {Engine} engine
 */
function newDefault(engine) {
  return function () {
    const conn = new engine.Connection();
    const opts = { name: 'name', isRecv: false, reliable: false, broadcast: false };
    assert.ok(new engine.Queue(opts, conn));
    assert.ok(new engine.Queue({ ...opts, isRecv: true, prefetch: 1 }, conn));
  };
}

/**
 * Test zero value options.
 *
 * @param {Engine} engine
 */
function newZero(engine) {
  return function () {
    const conn = new engine.Connection();
    const opts = {
      name: 'name',
      isRecv: false,
      reliable: false,
      broadcast: false,
      reconnectMillis: 0,
      confirmTimeoutMillis: 0,
    };
    assert.ok(new engine.Queue(opts, conn));
  };
}

/**
 * Test options with wrong values.
 *
 * @param {Engine} engine
 */
function newWrongOpts(engine) {
  return function () {
    const conn = new engine.Connection();
    const opts = { name: 'name', isRecv: false, reliable: false, broadcast: false };
    const other = engine === gmq.amqp ? new gmq.mqtt.Connection() : new gmq.amqp.Connection();

    assert.throws(() => new engine.Queue(null, conn));
    assert.throws(() => new engine.Queue([], conn));
    assert.throws(() => new engine.Queue(opts, other));
    assert.throws(() => new engine.Queue(opts));
    assert.throws(() => new engine.Queue({ ...opts, name: undefined }, conn));
    assert.throws(() => new engine.Queue({ ...opts, name: 'A@' }, conn));
    assert.throws(() => new engine.Queue({ ...opts, name: 'a..b' }, conn));
    assert.throws(() => new engine.Queue({ ...opts, isRecv: 0 }, conn));
    assert.throws(() => new engine.Queue({ ...opts, reliable: 0 }, conn));
    assert.throws(() => new engine.Queue({ ...opts, broadcast: 0 }, conn));
    assert.throws(() => new engine.Queue({ ...opts, reconnectMillis: 0.1 }, conn));
    assert.throws(() => new engine.Queue({ ...opts, reconnectMillis: -1 }, conn));
    assert.throws(() => new engine.Queue({ ...opts, confirmTimeoutMillis: 0.1 }, conn));

    if (engine === gmq.amqp) {
      const recvOpts = { ...opts, isRecv: true };
      assert.throws(() => new engine.Queue(recvOpts, conn));
      assert.throws(() => new engine.Queue({ ...recvOpts, prefetch: 0 }, conn));
      assert.throws(() => new engine.Queue({ ...recvOpts, prefetch: 65536 }, conn));
      assert.throws(() => new engine.Queue({ ...recvOpts, prefetch: 1.5 }, conn));
      assert.throws(() => new engine.Queue({ ...recvOpts, prefetch: 1, persistent: 0 }, conn));
    } else {
      assert.throws(() => new engine.Queue({ ...opts, sharedPrefix: 0 }, conn));
    }
  };
}

/**
 * Test queue properties after `new`.
 *
 * @param {Engine} engine
 */
function properties(engine) {
  return function () {
    const conn = new engine.Connection();
    const opts = { name: 'name', isRecv: false, reliable: false, broadcast: false };
    const queue = new engine.Queue(opts, conn);
    assert.strictEqual(queue.name(), 'name');
    assert.strictEqual(queue.isRecv(), false);
    assert.strictEqual(queue.status(), Status.Closed);

    const recvQueue = new engine.Queue({ ...opts, isRecv: true, prefetch: 1 }, conn);
    assert.strictEqual(recvQueue.isRecv(), true);
  };
}

/**
 * Test `connect()` without the message handler.
 *
 * @param {Engine} engine
 */
function connectNoHandler(engine) {
  return async function () {
    const conn = newConn(engine);
    const opts = { name: 'name', isRecv: true, reliable: true, broadcast: false, prefetch: 1 };
    const queue = newQueue(engine, opts, conn);
    assert.throws(
      () => queue.connect(),
      (err) => err instanceof GmqError && err.code === Errors.NoMsgHandler,
    );
    assert.strictEqual(queue.status(), Status.Closed);
    await assertGmqError(queue.connectAsync(1000), Errors.NoMsgHandler);

    // Senders do not need handlers.
    const sendQueue = newQueue(engine, { ...opts, isRecv: false }, conn);
    conn.connect();
    sendQueue.connect();
    await waitConnected(sendQueue);
  };
}

/**
 * Test `connect()` with the message handler and status events.
 *
 * @param {Engine} engine
 */
function connectWithHandler(engine) {
  return async function () {
    const conn = newConn(engine);
    const opts = { name: 'name', isRecv: true, reliable: false, broadcast: true, prefetch: 1 };
    const queue = newQueue(engine, opts, conn);
    queue.setMsgHandler((_queue, msg) => msg.ack());
    const statuses = [];
    queue.on(Events.Status, (status) => statuses.push(status));

    // The queue waits for the connection.
    queue.connect();
    assert.strictEqual(queue.status(), Status.Connecting);
    await lib.sleep(100);
    assert.strictEqual(queue.status(), Status.Connecting);
    conn.connect();
    await waitConnected(queue);
    assert.deepStrictEqual(statuses, [Status.Connecting, Status.Connected]);
  };
}

/**
 * Test `connect()` for a connected queue.
 *
 * @param {Engine} engine
 */
function connectAfterConnect(engine) {
  return async function () {
    const conn = newConn(engine);
    const opts = { name: 'name', isRecv: false, reliable: false, broadcast: true };
    const queue = newQueue(engine, opts, conn);
    let statusCount = 0;
    queue.on(Events.Status, () => statusCount++);
    conn.connect();
    queue.connect();
    await waitConnected(queue);
    queue.connect();
    await lib.sleep(100);
    assert.strictEqual(queue.status(), Status.Connected);
    assert.strictEqual(statusCount, 2);
  };
}

/**
 * Test `setMsgHandler()`.
 *
 * @param {Engine} engine
 */
function setMsgHandler(engine) {
  return function () {
    const conn = new engine.Connection();
    const opts = { name: 'name', isRecv: true, reliable: false, broadcast: false, prefetch: 1 };
    const queue = new engine.Queue(opts, conn);
    assert.throws(() => queue.setMsgHandler());
    assert.throws(() => queue.setMsgHandler({}));
    assert.doesNotThrow(() => queue.setMsgHandler((_queue, _msg) => {}));
  };
}

/**
 * Test `connectAsync()`.
 *
 * @param {Engine} engine
 */
function connectAsync(engine) {
  return async function () {
    const conn = newConn(engine);
    const opts = { name: 'name', isRecv: true, reliable: true, broadcast: false, prefetch: 1 };
    const queue = newQueue(engine, opts, conn);
    queue.setMsgHandler((_queue, msg) => msg.ack());

    await assert.rejects(queue.connectAsync(-1));
    await assert.rejects(queue.connectAsync(1.5));
    // Timeout when the connection is not connected and the queue keeps connecting.
    await assertGmqError(queue.connectAsync(100), Errors.ConnectTimeout);
    assert.strictEqual(queue.status(), Status.Connecting);

    await conn.connectAsync(3000);
    await queue.connectAsync(3000);
    assert.strictEqual(queue.status(), Status.Connected);
    // Already connected.
    await queue.connectAsync(1000);

    // Closing while connecting.
    const sendQueue = newQueue(engine, { ...opts, isRecv: false }, newConn(engine));
    const wait = sendQueue.connectAsync(3000);
    await sendQueue.close();
    await assertGmqError(wait, Errors.NotConnected);
  };
}

/**
 * Test `close()`.
 *
 * @param {Engine} engine
 */
function close(engine) {
  return async function () {
    const { queue } = await createConnRsc(engine);
    const statuses = [];
    queue.on(Events.Status, (status) => statuses.push(status));
    await queue.close();
    assert.deepStrictEqual(statuses, [Status.Closing, Status.Closed]);
    assert.strictEqual(queue.status(), Status.Closed);

    // Closing a queue that is not connected.
    const conn = new engine.Connection();
    const opts = { name: 'name', isRecv: false, reliable: false, broadcast: false };
    await new engine.Queue(opts, conn).close();
  };
}

/**
 * Test `close()` for a closed queue and reconnecting.
 *
 * @param {Engine} engine
 */
function closeAfterClose(engine) {
  return async function () {
    const { queue } = await createConnRsc(engine);
    await queue.close();
    await queue.close();
    assert.strictEqual(queue.status(), Status.Closed);

    // The closed queue can be connected again.
    queue.connect();
    await waitConnected(queue);
  };
}

/**
 * Test sending errors.
 *
 * @param {Engine} engine
 */
function sendError(engine) {
  return async function () {
    const conn = newConn(engine);
    const opts = { name: 'name', isRecv: false, reliable: false, broadcast: false };
    const sendQueue = newQueue(engine, opts, conn);
    const recvQueue = newQueue(engine, { ...opts, isRecv: true, prefetch: 1 }, conn);
    recvQueue.setMsgHandler((_queue, msg) => msg.ack());

    const wrongArgs = async (promise) => {
      await assert.rejects(promise, (err) => !(err instanceof GmqError));
    };
    await wrongArgs(sendQueue.sendMsg('payload'));
    await wrongArgs(sendQueue.sendMsg(Buffer.from('a'), []));
    await wrongArgs(sendQueue.sendMsg(Buffer.from('a'), { contentType: 1 }));
    await wrongArgs(sendQueue.sendMsg(Buffer.from('a'), { headers: {} }));
    await wrongArgs(sendQueue.sendMsg(Buffer.from('a'), { headers: [['k']] }));
    await wrongArgs(sendQueue.sendMsg(Buffer.from('a'), { headers: [['k', 1]] }));
    await assertGmqError(sendQueue.sendMsg(Buffer.from('a')), Errors.NotConnected);
    await assertGmqError(recvQueue.sendMsg(Buffer.from('a')), Errors.QueueIsReceiver);
    if (engine === gmq.mqtt) {
      assert.throws(() => sendQueue.checkMsgSize(Buffer.from('a')));
      assert.throws(() => sendQueue.checkMsgSize(1, []));
    }

    conn.connect();
    sendQueue.connect();
    recvQueue.connect();
    await waitConnected(sendQueue);
    await waitConnected(recvQueue);
    await assertGmqError(recvQueue.sendMsg(Buffer.from('a')), Errors.QueueIsReceiver);
    await sendQueue.sendMsg(Buffer.alloc(0));
    await sendQueue.sendMsg(Buffer.from('a'), { contentType: null, headers: null });

    await assert.rejects(sendQueue.ack({}));
    await assert.rejects(sendQueue.nack({}));
  };
}

/**
 * Test reconnecting by closing/connecting the associated connection.
 *
 * @param {Engine} engine
 */
function reconnect(engine) {
  return async function () {
    const { conn, queue } = await createConnRsc(engine);
    const statuses = [];
    queue.on(Events.Status, (status) => statuses.push(status));

    await conn.close();
    await expectWithin(
      () => statuses.includes(engine === gmq.amqp ? Status.Disconnected : Status.Connecting),
      () => `statuses ${statuses.map((s) => s.description)}`,
    );
    conn.connect();
    await waitConnected(queue, 5000);
  };
}

/**
 * Send unicast data to one receiver.
 *
 * @param {Engine} engine
 */
function dataUnicast1to1(engine) {
  return async function () {
    const opts = {
      name: 'name',
      reliable: false,
      broadcast: false,
      sharedPrefix: '$share/general-mq/',
    };
    const {
      queues: [sendQueue],
      handlers: [handler],
    } = await createMsgRsc(engine, opts, 1);

    for (const data of ['1', '2']) {
      await sendQueue.sendMsg(Buffer.from(data));
    }
    await expectWithin(
      () => handler.messages.length === 2,
      () => `received ${handler.messages.length}/2`,
    );
    assert.deepStrictEqual(handler.messages.sort(), ['1', '2']);
  };
}

/**
 * Send unicast data to 3 receivers.
 *
 * @param {Engine} engine
 */
function dataUnicast1to3(engine) {
  return async function () {
    const opts = {
      name: 'name',
      reliable: false,
      broadcast: false,
      sharedPrefix: '$share/general-mq/',
    };
    const { queues, handlers } = await createMsgRsc(engine, opts, 3);
    const sendQueue = queues[0];

    const dataset = ['1', '2', '3', '4', '5', '6'];
    for (const data of dataset) {
      await sendQueue.sendMsg(Buffer.from(data));
    }
    const received = () => handlers.flatMap((h) => h.messages);
    await expectWithin(
      () => received().length === dataset.length,
      () => `received ${received().length}/${dataset.length}`,
    );
    await lib.sleep(200);
    assert.deepStrictEqual(received().sort(), dataset);
    for (const [i, handler] of handlers.entries()) {
      assert.ok(handler.messages.length > 0, `handler ${i} receives nothing`);
    }
  };
}

/**
 * Send broadcast data to one receiver.
 *
 * @param {Engine} engine
 */
function dataBroadcast1to1(engine) {
  return async function () {
    const opts = { name: 'name', reliable: false, broadcast: true };
    const {
      queues: [sendQueue],
      handlers: [handler],
    } = await createMsgRsc(engine, opts, 1);

    for (const data of ['1', '2']) {
      await sendQueue.sendMsg(Buffer.from(data));
    }
    await expectWithin(
      () => handler.messages.length === 2,
      () => `received ${handler.messages.length}/2`,
    );
    assert.deepStrictEqual(handler.messages.sort(), ['1', '2']);
  };
}

/**
 * Send broadcast data to 3 receivers.
 *
 * @param {Engine} engine
 */
function dataBroadcast1to3(engine) {
  return async function () {
    const opts = { name: 'name', reliable: false, broadcast: true };
    const { queues, handlers } = await createMsgRsc(engine, opts, 3);
    const sendQueue = queues[0];

    for (const data of ['1', '2']) {
      await sendQueue.sendMsg(Buffer.from(data));
    }
    for (const [i, handler] of handlers.entries()) {
      await expectWithin(
        () => handler.messages.length === 2,
        () => `handler ${i} received ${handler.messages.length}/2`,
      );
      assert.deepStrictEqual(handler.messages.sort(), ['1', '2'], `handler ${i}`);
    }
  };
}

/**
 * Send reliable data while the receiver is offline, and then the receiver will receive the data
 * after reconnecting. AMQP closes the receiver queue. MQTT queues unsubscribe topics when closing
 * and new connections start clean sessions (the same as Rust), so the network of the receiver
 * with the persistent session fails and it resumes the session when reconnecting automatically.
 * Kicking clients by EMQX discards sessions, so this uses a TCP proxy.
 *
 * @param {Engine} engine
 * @param {boolean} persistent
 */
function dataReliable(engine, persistent = false) {
  return async function () {
    const opts = { name: 'reliable', reliable: true, broadcast: false };
    if (persistent) {
      opts.persistent = true;
    }
    // MQTT receivers connect through the proxy to simulate network failures.
    const proxy = engine === gmq.mqtt ? await lib.startProxy(1883) : null;
    proxies.push(proxy);
    const recvConnOpts = proxy ? { uri: `mqtt://127.0.0.1:${proxy.port}` } : undefined;
    const { conns, queues, handlers } = await createMsgRsc(engine, opts, 1, recvConnOpts);
    const [sendQueue, recvQueue] = queues;
    const [handler] = handlers;

    await sendQueue.sendMsg(Buffer.from('1'));
    await expectWithin(() => handler.messages.length === 1, 'cannot receive 1');
    assert.deepStrictEqual(handler.messages, ['1']);

    if (engine === gmq.amqp) {
      await recvQueue.close();
      await sendQueue.sendMsg(Buffer.from('2'));
      recvQueue.connect();
    } else {
      // The persistent session keeps messages while the connection is lost.
      const recvConn = conns[1];
      recvConn.on(Events.Error, () => {});
      const notConnected = lib.waitStatus(recvConn, (s) => s !== Status.Connected);
      proxy.drop();
      await notConnected;
      await sendQueue.sendMsg(Buffer.from('2'));
    }
    await expectWithin(() => handler.messages.includes('2'), 'cannot receive 2', 5000);
    // The broker redelivers messages that the PUBACK is lost because of the network failure.
    assert.deepStrictEqual([...new Set(handler.messages)], ['1', '2']);
  };
}

/**
 * Send unreliable data while the receiver is offline, and then the receiver MAY receive the data
 * after reconnecting.
 *
 * @param {Engine} engine
 */
function dataBestEffort(engine) {
  return async function () {
    const opts = { name: 'name', reliable: false, broadcast: false };
    const { queues, handlers } = await createMsgRsc(engine, opts, 1);
    const [sendQueue, recvQueue] = queues;
    const [handler] = handlers;

    await sendQueue.sendMsg(Buffer.from('1'));
    await expectWithin(() => handler.messages.length === 1, 'cannot receive 1');

    await recvQueue.close();
    await sendQueue.sendMsg(Buffer.from('2'));
    recvQueue.connect();
    await waitConnected(recvQueue);
    await sendQueue.sendMsg(Buffer.from('3'));
    await expectWithin(() => handler.messages.includes('3'), 'cannot receive 3');
    assert.strictEqual(handler.messages[0], '1');
  };
}

/**
 * Send data and negatively acknowledge. AMQP receives the data again and MQTT drops the data.
 *
 * @param {Engine} engine
 */
function dataNack(engine) {
  return async function () {
    const opts = { name: 'name', reliable: true, broadcast: engine === gmq.mqtt };
    const {
      queues: [sendQueue],
      handlers: [handler],
    } = await createMsgRsc(engine, opts, 1);

    handler.useNack = true;
    await sendQueue.sendMsg(Buffer.from('1'));
    await expectWithin(() => handler.nacks.length > 0, 'cannot receive nack');
    handler.useNack = false;

    if (engine === gmq.amqp) {
      await expectWithin(() => handler.messages.length === 1, 'cannot receive again');
      assert.deepStrictEqual(handler.messages, ['1']);
    } else {
      await sendQueue.sendMsg(Buffer.from('2'));
      await expectWithin(() => handler.messages.length === 1, 'cannot receive 2');
      await lib.sleep(500);
      assert.deepStrictEqual(handler.messages, ['2']);
      assert.deepStrictEqual(handler.nacks, ['1']);
    }
    assert.deepStrictEqual(handler.errors, []);
  };
}

/**
 * Send data with content types and headers.
 *
 * @param {Engine} engine
 */
function dataContentType(engine) {
  return async function () {
    const opts = { name: 'content', reliable: true, broadcast: false };
    const {
      queues: [sendQueue, recvQueue],
    } = await createMsgRsc(engine, opts, 1);
    const handler = new TestContentHandler();
    recvQueue.setMsgHandler(handler.onMessage);

    if (engine === gmq.amqp) {
      // AMQP does not limit the message size.
      assert.doesNotThrow(() => sendQueue.checkMsgSize(1 << 30, { contentType: 'text/plain' }));
    }

    const dataset = [
      {
        payload: '1',
        contentType: 'application/x-protobuf',
        headers: [
          ['k1', 'v1'],
          ['k2', 'v2'],
        ],
      },
      { payload: '2', contentType: null, headers: [] },
      { payload: '3', contentType: null, headers: [['k', 'v']] },
    ];
    for (const { payload, contentType, headers } of dataset) {
      const props = {};
      if (contentType) {
        props.contentType = contentType;
      }
      if (headers.length) {
        props.headers = headers;
      }
      await sendQueue.sendMsg(Buffer.from(payload), props);
    }
    await expectWithin(
      () => handler.contents.length === dataset.length,
      () => `received ${handler.contents.length}/${dataset.length}`,
    );
    assert.deepStrictEqual(handler.contents, dataset);
  };
}

/**
 * Test the declaration error of conflicting AMQP resources.
 */
function amqpDeclareError() {
  return async function () {
    const exchange = 'conflict.exchange';
    const queueName = 'conflict.queue';
    const testQueues = [];
    await lib.deleteRabbitmqRsc('exchanges', exchange);
    await lib.deleteRabbitmqRsc('queues', queueName);
    await lib.putRabbitmqRsc('exchanges', exchange, { type: 'direct', durable: false });
    await lib.putRabbitmqRsc('queues', queueName, {
      durable: true,
      arguments: { 'x-max-length': 10 },
    });
    try {
      const conn = newConn(gmq.amqp);
      // The fanout exchange conflicts with the direct one, and the queue without arguments
      // conflicts with the one with `x-max-length`.
      const optsList = [
        { name: exchange, isRecv: true, reliable: false, broadcast: true, prefetch: 1 },
        { name: queueName, isRecv: false, reliable: false, broadcast: false },
      ];
      const errors = [];
      for (const opts of optsList) {
        const queue = newQueue(gmq.amqp, { ...opts, reconnectMillis: 100 }, conn);
        queue.setMsgHandler((_queue, msg) => msg.ack());
        queue.on(Events.Error, (err) => errors.push(err.message));
        testQueues.push(queue);
      }
      for (const queue of testQueues) {
        queue.connect();
      }
      conn.connect();

      await expectWithin(
        () => errors.some((e) => e.includes(exchange)) && errors.some((e) => e.includes(queueName)),
        () => `errors: ${errors}`,
        3000,
      );
      for (const queue of testQueues) {
        assert.notStrictEqual(queue.status(), Status.Connected);
      }

      // `connectAsync()` gets the first error.
      const queue = newQueue(gmq.amqp, optsList[1], conn);
      testQueues.push(queue);
      await assert.rejects(queue.connectAsync(3000), (err) => err.message.includes(queueName));
    } finally {
      // Retrying queues declare resources again, so close them before deleting resources.
      for (const queue of testQueues) {
        await queue.close();
      }
      await lib.deleteRabbitmqRsc('exchanges', exchange);
      await lib.deleteRabbitmqRsc('queues', queueName);
    }
  };
}

/**
 * Test status events for closing by the broker.
 */
function amqpStatusClosedByBroker() {
  return async function () {
    const existing = await lib.rabbitmqConnectionNames();
    const conn = newConn(gmq.amqp, { reconnectMillis: 10000 });
    const opts = { name: 'watch.queue', isRecv: false, reliable: false, broadcast: false };
    const queue = newQueue(gmq.amqp, { ...opts, reconnectMillis: 10000 }, conn);
    conn.connect();
    queue.connect();
    await waitConnected(queue);

    const notConnected = (s) => s !== Status.Connected;
    // The management API may take seconds to list new connections.
    const connWait = lib.waitStatus(conn, notConnected, 15000);
    const queueWait = lib.waitStatus(queue, notConnected, 15000);
    await lib.closeRabbitmqConnections(existing);
    await connWait;
    await queueWait;
  };
}

/**
 * Test the queue status when the broker deletes the queue. The consumer is cancelled and the
 * queue declares the queue again.
 */
function amqpQueueDeleted() {
  return async function () {
    const name = 'deleted.queue';
    const {
      queues: [sendQueue, recvQueue],
      handlers: [handler],
    } = await createMsgRsc(
      gmq.amqp,
      { name, reliable: true, broadcast: false, reconnectMillis: 100 },
      1,
    );
    const statuses = [];
    recvQueue.on(Events.Status, (status) => statuses.push(status));

    await lib.deleteRabbitmqRsc('queues', name);
    await expectWithin(
      () => statuses.includes(Status.Disconnected),
      () => `statuses ${statuses.map((s) => s.description)}`,
      3000,
    );
    await waitConnected(recvQueue);
    await waitConnected(sendQueue);
    await sendQueue.sendMsg(Buffer.from('1'));
    await expectWithin(() => handler.messages.length === 1, 'cannot receive 1');
  };
}

/**
 * Test publisher confirms.
 */
function amqpDataConfirm() {
  return async function () {
    const name = 'confirm.queue';
    try {
      const {
        queues: [queue],
      } = await createMsgRsc(gmq.amqp, { name, reliable: true, broadcast: false }, 0);

      await queue.sendMsg(Buffer.from('ack'));
      const results = await Promise.allSettled(
        [...Array(50).keys()].map((i) => queue.sendMsg(Buffer.from(`${i}`))),
      );
      for (const result of results) {
        assert.strictEqual(result.status, 'fulfilled', `${result.reason}`);
      }

      await lib.deleteRabbitmqRsc('queues', name);
      await assertGmqError(queue.sendMsg(Buffer.from('unroutable')), Errors.Unroutable);

      await lib.putRabbitmqRsc('queues', name, {
        durable: true,
        arguments: { 'x-max-length': 0, 'x-overflow': 'reject-publish' },
      });
      await assertGmqError(queue.sendMsg(Buffer.from('nack')), Errors.Nacked);
    } finally {
      await lib.deleteRabbitmqRsc('queues', name);
    }
  };
}

/**
 * Test publisher confirms with the channel closed by the broker.
 */
function amqpDataConfirmClosed() {
  return async function () {
    const exchange = 'confirm.exchange';
    try {
      const {
        queues: [queue],
      } = await createMsgRsc(
        gmq.amqp,
        { name: exchange, reliable: true, broadcast: true, reconnectMillis: 100 },
        0,
      );
      const errors = [];
      queue.on(Events.Error, (err) => errors.push(err));

      // Broadcast messages without receivers are not errors.
      await queue.sendMsg(Buffer.from('no-receiver'));

      // The broker closes the channel when publishing to a deleted exchange.
      await lib.deleteRabbitmqRsc('exchanges', exchange);
      await assertGmqError(queue.sendMsg(Buffer.from('closed')), Errors.ConnectionLost);
      await assertGmqError(queue.sendMsg(Buffer.from('after-closed')), Errors.NotConnected);

      // The queue reconnects with a new channel and declares the exchange again.
      await waitConnected(queue);
      await queue.sendMsg(Buffer.from('reconnected'));
      assert.ok(errors.length > 0, 'should receive the channel error');
    } finally {
      await lib.deleteRabbitmqRsc('exchanges', exchange);
    }
  };
}

/**
 * Test the confirm timeout with a very short timeout.
 */
function amqpConfirmTimeout() {
  return async function () {
    const name = 'confirm.timeout';
    try {
      const {
        queues: [queue],
      } = await createMsgRsc(
        gmq.amqp,
        { name, reliable: true, broadcast: false, confirmTimeoutMillis: 1 },
        0,
      );
      // 1 millisecond is too short to receive confirms for most messages.
      const results = await Promise.allSettled(
        [...Array(100).keys()].map((i) => queue.sendMsg(Buffer.from(`${i}`))),
      );
      const timeouts = results.filter(
        (r) => r.status === 'rejected' && r.reason.code === Errors.ConfirmTimeout,
      );
      assert.ok(timeouts.length > 0, 'no confirm timeout');
      // Late confirms are ignored and the queue keeps working.
      await lib.sleep(200);
      assert.strictEqual(queue.status(), Status.Connected);
    } finally {
      await lib.deleteRabbitmqRsc('queues', name);
    }
  };
}

/**
 * Test receive maximum and acknowledgements.
 */
function mqttDataReceiveMaximum() {
  return async function () {
    const name = 'receive-max';
    const sendConn = newMqttConn('sender');
    const recvConn = newMqttConn('receiver', { receiveMaximum: 1 });
    const opts = { name, isRecv: false, reliable: true, broadcast: true };
    const sendQueue = newQueue(gmq.mqtt, opts, sendConn);
    const recvQueue = newQueue(gmq.mqtt, { ...opts, isRecv: true }, recvConn);
    const handler = new TestHoldMsgHandler();
    recvQueue.setMsgHandler(handler.onMessage);
    await sendConn.connectAsync(3000);
    await recvConn.connectAsync(3000);
    await sendQueue.connectAsync(3000);
    await recvQueue.connectAsync(3000);

    for (const payload of ['1', '2']) {
      await sendQueue.sendMsg(Buffer.from(payload));
    }

    // Only the first message is received before acknowledging.
    await lib.sleep(500);
    let messages = handler.take();
    assert.strictEqual(messages.length, 1);
    const first = messages[0];
    assert.strictEqual(first.payload.toString(), '1');
    // Holding the acknowledgement does not block other packets such as PINGRESP and SUBACK.
    const other = newQueue(gmq.mqtt, { ...opts, name: 'other', isRecv: true }, recvConn);
    other.setMsgHandler((_queue, msg) => msg.ack());
    await other.connectAsync(3000);

    await first.ack();
    // Acknowledging again is skipped and does not close the connection.
    await first.ack();
    await expectWithin(() => (messages = handler.take()).length > 0, 'cannot receive 2');
    const second = messages[0];
    assert.strictEqual(second.payload.toString(), '2');
    assert.strictEqual(recvConn.status(), Status.Connected);

    // Acknowledging after closing the connection is skipped.
    await recvConn.close();
    await second.ack();
  };
}

/**
 * Test the packet size limit.
 */
function mqttDataPacketSize() {
  return async function () {
    const maxPacketSize = 1024;
    const name = 'packet-size';
    const sendConn = newMqttConn('sender', { maxPacketSize });
    const recvConn = newMqttConn('receiver');
    const sendQueues = [false, true].map((reliable) =>
      newQueue(gmq.mqtt, { name, isRecv: false, reliable, broadcast: true }, sendConn),
    );
    const recvQueue = newQueue(
      gmq.mqtt,
      { name, isRecv: true, reliable: false, broadcast: true },
      recvConn,
    );
    const handler = new TestRecvMsgHandler();
    recvQueue.setMsgHandler(handler.onMessage);
    await sendConn.connectAsync(3000);
    await recvConn.connectAsync(3000);
    for (const queue of [...sendQueues, recvQueue]) {
      await queue.connectAsync(3000);
    }

    // Fixed header (1 byte) + Remaining Length (2 bytes) + topic length (2 bytes) + topic +
    // properties length (1 byte), and the packet identifier (2 bytes) for QoS 1.
    const qos0PayloadLen = maxPacketSize - 3 - 2 - name.length - 1;
    const qos1PayloadLen = qos0PayloadLen - 2;
    // The content type property: identifier (1 byte) + string length (2 bytes) + string.
    const ct = { contentType: 'abc' };
    const ctLen = 1 + 2 + 3;
    // The user property: identifier (1 byte) + key length (2 bytes) + key + value length (2
    // bytes) + value.
    const header = { headers: [['k', 'vv']] };
    const headerLen = 1 + 2 + 1 + 2 + 2;
    const [q0, q1] = sendQueues;
    const dataset = [
      [q0, qos0PayloadLen + 1, false, undefined],
      [q1, qos1PayloadLen + 1, false, undefined],
      [q1, qos0PayloadLen, false, undefined],
      [q0, qos0PayloadLen - ctLen + 1, false, ct],
      [q0, qos0PayloadLen - headerLen + 1, false, header],
      [q0, qos0PayloadLen, true, undefined],
      [q1, qos1PayloadLen, true, undefined],
      [q0, qos0PayloadLen - ctLen, true, ct],
      [q0, qos0PayloadLen - headerLen, true, header],
    ];
    for (const [i, [queue, len, ok, props]] of dataset.entries()) {
      const desc = `case ${i}`;
      const payload = Buffer.alloc(len, 'a');
      if (ok) {
        assert.doesNotThrow(() => queue.checkMsgSize(len, props), desc);
        await queue.sendMsg(payload, props);
      } else {
        assert.throws(
          () => queue.checkMsgSize(len, props),
          (err) => err.code === Errors.PacketTooLarge,
          desc,
        );
        await assertGmqError(queue.sendMsg(payload, props), Errors.PacketTooLarge, desc);
      }
    }

    await expectWithin(
      () => handler.messages.length === 4,
      () => `received ${handler.messages.length}/4`,
    );
    const lens = handler.messages.map((m) => m.length).sort();
    const expectLens = [
      qos0PayloadLen - ctLen,
      qos0PayloadLen - headerLen,
      qos1PayloadLen,
      qos0PayloadLen,
    ].sort();
    assert.deepStrictEqual(lens, expectLens);
    assert.strictEqual(sendConn.status(), Status.Connected);
  };
}

/**
 * Test results of PUBACK.
 */
function mqttDataConfirm() {
  return async function () {
    const conn = newMqttConn('sender');
    const opts = { isRecv: false, reliable: true };
    const unicast = newQueue(
      gmq.mqtt,
      { ...opts, name: 'confirm-unicast', broadcast: false },
      conn,
    );
    const broadcast = newQueue(
      gmq.mqtt,
      { ...opts, name: 'confirm-broadcast', broadcast: true },
      conn,
    );
    await conn.connectAsync(3000);
    await unicast.connectAsync(3000);
    await broadcast.connectAsync(3000);

    // Messages without receivers are unroutable for unicast and ok for broadcast.
    await assertGmqError(unicast.sendMsg(Buffer.from('unicast')), Errors.Unroutable);
    await broadcast.sendMsg(Buffer.from('broadcast'));

    // Pending confirms are rejected when the connection is closed.
    const pending = broadcast.sendMsg(Buffer.from('closing')).then(
      () => null,
      (err) => err,
    );
    await conn.close();
    const err = await pending;
    if (err) {
      assert.strictEqual(err.code, Errors.ConnectionLost);
    }
  };
}

/**
 * Test reconnecting after the broker kicks the connection.
 */
function mqttKick() {
  return async function () {
    for (const cleanSession of [true, false]) {
      const desc = `cleanSession ${cleanSession}`;
      const sendConn = newMqttConn('sender');
      const recvConn = newMqttConn('receiver', { cleanSession });
      const opts = { name: 'kick', isRecv: false, reliable: true, broadcast: true };
      const sendQueue = newQueue(gmq.mqtt, opts, sendConn);
      const recvQueue = newQueue(gmq.mqtt, { ...opts, isRecv: true }, recvConn);
      const handler = new TestRecvMsgHandler();
      recvQueue.setMsgHandler(handler.onMessage);
      const connStatuses = [];
      recvConn.on(Events.Status, (status) => connStatuses.push(status));
      const queueStatuses = [];
      recvQueue.on(Events.Status, (status) => queueStatuses.push(status));
      recvConn.on(Events.Error, () => {});

      await sendConn.connectAsync(3000);
      await recvConn.connectAsync(3000);
      await sendQueue.connectAsync(3000);
      await recvQueue.connectAsync(3000);
      connStatuses.splice(0);
      queueStatuses.splice(0);

      const notConnected = lib.waitStatus(recvConn, (s) => s !== Status.Connected);
      await lib.kickEmqxClient(clientIds.get(recvConn));
      await notConnected;
      await lib.waitStatus(recvConn, (s) => s === Status.Connected, 5000);
      await waitConnected(recvQueue);
      assert.ok(queueStatuses.includes(Status.Connecting), desc);
      assert.ok(connStatuses.includes(Status.Disconnected), desc);
      assert.ok(connStatuses.includes(Status.Connecting), desc);

      await sendQueue.sendMsg(Buffer.from('after-kick'));
      await expectWithin(() => handler.messages.length > 0, `${desc} cannot receive`);
      assert.deepStrictEqual(handler.messages, ['after-kick'], desc);
      await afterEach();
    }
  };
}

module.exports = {
  afterEach,
  newDefault,
  newZero,
  newWrongOpts,
  properties,
  connectNoHandler,
  connectWithHandler,
  connectAfterConnect,
  setMsgHandler,
  connectAsync,
  close,
  closeAfterClose,
  sendError,
  reconnect,
  dataUnicast1to1,
  dataUnicast1to3,
  dataBroadcast1to1,
  dataBroadcast1to3,
  dataReliable,
  dataBestEffort,
  dataNack,
  dataContentType,
  amqpDeclareError,
  amqpStatusClosedByBroker,
  amqpQueueDeleted,
  amqpDataConfirm,
  amqpDataConfirmClosed,
  amqpConfirmTimeout,
  mqttDataReceiveMaximum,
  mqttDataPacketSize,
  mqttDataConfirm,
  mqttKick,
};
