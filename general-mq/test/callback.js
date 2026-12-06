'use strict';

const assert = require('assert');
const { promisify } = require('util');

const gmq = require('..');
const cb = require('../lib/callback');
const { Errors, Status } = require('../lib/constants');

const lib = require('./lib');

/** Queues and connections to close after each test. */
const rscs = [];

async function afterEach() {
  let withErr = null;
  for (;;) {
    const rsc = rscs.pop();
    if (!rsc) {
      break;
    }
    await promisify(rsc.close.bind(rsc))().catch((err) => (withErr = err));
  }
  assert.ok(!withErr, withErr);
}

/**
 * @param {Object} engine The `async` engine.
 * @returns {Object} The callback engine.
 */
function cbEngine(engine) {
  return engine === gmq.amqp ? cb.amqp : cb.mqtt;
}

/**
 * Test callback functions of connections.
 *
 * @param {Object} engine
 */
function connection(engine) {
  return async function () {
    const Connection = cbEngine(engine).Connection;
    const conn = new Connection();
    rscs.push(conn);
    assert.ok(conn instanceof engine.Connection);

    // Errors are passed to the callback.
    await assert.rejects(promisify(conn.connectAsync.bind(conn))(-1));

    await promisify(conn.connectAsync.bind(conn))(3000);
    assert.strictEqual(conn.status(), Status.Connected);
    await promisify(conn.close.bind(conn))();
    assert.strictEqual(conn.status(), Status.Closed);

    // The callback is optional.
    conn.connect();
    conn.close();
    assert.ok(await lib.waitFor(() => conn.status() === Status.Closed));
  };
}

/**
 * Test callback functions of queues.
 *
 * @param {Object} engine
 */
function queue(engine) {
  return async function () {
    const { Connection, Queue } = cbEngine(engine);
    const conn = new Connection();
    rscs.push(conn);
    const name = 'callback';
    const opts = { name, isRecv: false, reliable: true, broadcast: true, prefetch: 1 };
    const sendQueue = new Queue(opts, conn);
    rscs.push(sendQueue);
    const recvQueue = new Queue({ ...opts, isRecv: true }, conn);
    rscs.push(recvQueue);
    assert.ok(sendQueue instanceof engine.Queue);

    const received = [];
    const ackErrors = [];
    recvQueue.setMsgHandler((q, msg) => {
      const payload = msg.payload.toString();
      const done = (err) => {
        if (err) {
          ackErrors.push(err);
        }
        received.push(payload);
      };
      if (payload === 'nack') {
        if (engine === gmq.mqtt) {
          q.nack(msg, done);
        } else if (!received.includes('nack')) {
          // AMQP requeues the message, so acknowledge it next time.
          q.nack(msg, done);
        } else {
          q.ack(msg, done);
        }
      } else {
        q.ack(msg, done);
      }
    });

    const send = promisify(sendQueue.sendMsg.bind(sendQueue));
    await assert.rejects(promisify(recvQueue.connectAsync.bind(recvQueue))(-1));
    await assert.rejects(send('wrong'));
    await assert.rejects(send(Buffer.from('a')), (err) => err.code === Errors.NotConnected);

    await promisify(conn.connectAsync.bind(conn))(3000);
    await promisify(sendQueue.connectAsync.bind(sendQueue))(3000);
    await promisify(recvQueue.connectAsync.bind(recvQueue))(3000);

    // `props` is optional.
    await new Promise((resolve, reject) => {
      sendQueue.sendMsg(Buffer.from('1'), (err) => (err ? reject(err) : resolve()));
    });
    await send(Buffer.from('2'), { contentType: 'text/plain' });
    await send(Buffer.from('nack'));
    // The callback is optional.
    sendQueue.sendMsg(Buffer.from('3'));

    const expected = engine === gmq.amqp ? 5 : 4;
    assert.ok(
      await lib.waitFor(() => received.length === expected),
      `received ${received.length}/${expected}`,
    );
    assert.deepStrictEqual(ackErrors, []);
    assert.deepStrictEqual([...new Set(received)].sort(), ['1', '2', '3', 'nack']);

    await new Promise((resolve) => {
      recvQueue.ack({}, (err) => {
        assert.ok(err);
        resolve();
      });
    });
    await new Promise((resolve) => {
      recvQueue.nack({}, (err) => {
        assert.ok(err);
        resolve();
      });
    });

    await promisify(recvQueue.close.bind(recvQueue))();
    assert.strictEqual(recvQueue.status(), Status.Closed);
  };
}

module.exports = {
  afterEach,
  connection,
  queue,
};
