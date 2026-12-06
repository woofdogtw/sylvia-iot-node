'use strict';

const assert = require('assert');

const gmq = require('..');
const { GmqError } = gmq;
const { Errors, Events, Status } = require('../lib/constants');

const lib = require('./lib');

/**
 * @typedef {Object} Engine
 * @property {AmqpConnection|MqttConnection} Connection
 * @property {AmqpQueue|MqttQueue} Queue
 */

/** Connections to close after each test. */
const conns = [];

async function afterEach() {
  let withErr = null;
  for (;;) {
    const conn = conns.pop();
    if (!conn) {
      assert.ok(!withErr, withErr);
      return;
    }
    await conn.close().catch((err) => (withErr = err));
  }
}

/**
 * @param {Engine} engine
 * @returns {string}
 */
function scheme(engine) {
  return engine === gmq.amqp ? 'amqp' : 'mqtt';
}

/**
 * @param {Engine} engine
 * @param {boolean} tls
 * @returns {number}
 */
function brokerPort(engine, tls) {
  if (engine === gmq.amqp) {
    return tls ? 5671 : 5672;
  }
  return tls ? 8883 : 1883;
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
 * Test default options.
 *
 * @param {Engine} engine
 */
function newDefault(engine) {
  return function () {
    assert.ok(new engine.Connection());
    assert.ok(new engine.Connection({}));
  };
}

/**
 * Test zero value options.
 *
 * @param {Engine} engine
 */
function newZero(engine) {
  return function () {
    const opts = {
      uri: `${scheme(engine)}://localhost`,
      connectTimeoutMillis: 0,
      reconnectMillis: 0,
    };
    if (engine === gmq.mqtt) {
      opts.maxPacketSize = 0;
      opts.receiveMaximum = 0;
    }
    assert.ok(new engine.Connection(opts));
  };
}

/**
 * Test options with wrong values.
 *
 * @param {Engine} engine
 */
function newWrongOpts(engine) {
  return function () {
    assert.throws(() => new engine.Connection(null));
    assert.throws(() => new engine.Connection([]));
    assert.throws(() => new engine.Connection({ connectTimeoutMillis: 0.1 }));
    assert.throws(() => new engine.Connection({ connectTimeoutMillis: -1 }));
    assert.throws(() => new engine.Connection({ reconnectMillis: 0.1 }));
    assert.throws(() => new engine.Connection({ tlsOptions: true }));
    assert.throws(() => new engine.Connection({ tlsOptions: [] }));

    if (engine === gmq.mqtt) {
      assert.throws(() => new engine.Connection({ clientId: '012345678901234567890123' }));
      assert.throws(() => new engine.Connection({ clientId: '' }));
      assert.throws(() => new engine.Connection({ clientId: 'client_id' }));
      assert.throws(() => new engine.Connection({ clientId: 1 }));
      assert.throws(() => new engine.Connection({ cleanSession: 0 }));
      assert.throws(() => new engine.Connection({ maxPacketSize: -1 }));
      assert.throws(() => new engine.Connection({ maxPacketSize: 0x100000000 }));
      assert.throws(() => new engine.Connection({ receiveMaximum: 65536 }));
      assert.throws(() => new engine.Connection({ receiveMaximum: 1.5 }));
      assert.ok(new engine.Connection({ clientId: 'client-ID-0123' }));
    }
  };
}

/**
 * Test wrong URIs. Errors must not expose passwords.
 *
 * @param {Engine} engine
 */
function newWrongUri(engine) {
  return function () {
    const other = engine === gmq.amqp ? 'mqtt' : 'amqp';
    const uris = [1, '', ':://', `${other}://localhost`, 'http://localhost'];
    for (const uri of uris) {
      assert.throws(() => new engine.Connection({ uri }), `uri ${uri}`);
    }
    try {
      new engine.Connection({ uri: `${other}://user:secret-password@localhost` });
      assert.fail('should throw');
    } catch (err) {
      assert.ok(!err.message.includes('secret-password'), err.message);
    }
    assert.ok(new engine.Connection({ uri: `${scheme(engine)}://[::1]:1234` }));
    assert.ok(new engine.Connection({ uri: `${scheme(engine)}s://user:pass@localhost` }));
  };
}

/**
 * Test connection properties after `new`.
 *
 * @param {Engine} engine
 */
function properties(engine) {
  return function () {
    const conn = new engine.Connection();
    assert.strictEqual(conn.status(), Status.Closed);
  };
}

/**
 * Test `connect()` without handlers.
 *
 * @param {Engine} engine
 */
function connectNoHandler(engine) {
  return async function () {
    const conn = newConn(engine);
    assert.doesNotThrow(() => conn.connect());
    assert.ok(await lib.waitFor(() => conn.status() === Status.Connected), 'not connected');
  };
}

/**
 * Test `connect()` with handlers.
 *
 * @param {Engine} engine
 */
function connectWithHandler(engine) {
  return async function () {
    const conn = newConn(engine);
    const statuses = [];
    conn.on(Events.Status, (status) => statuses.push(status));
    conn.connect();
    await lib.waitStatus(conn, (s) => s === Status.Connected);
    assert.deepStrictEqual(statuses, [Status.Connecting, Status.Connected]);
  };
}

/**
 * Test `connect()` for a connected connection.
 *
 * @param {Engine} engine
 */
function connectAfterConnect(engine) {
  return async function () {
    const conn = newConn(engine);
    let connectedCount = 0;
    conn.on(Events.Status, (status) => {
      if (status === Status.Connected) {
        connectedCount++;
      }
    });
    conn.connect();
    await lib.waitStatus(conn, (s) => s === Status.Connected);
    conn.connect();
    await lib.sleep(500);
    assert.strictEqual(connectedCount, 1);
  };
}

/**
 * Test the connect timeout with a server that accepts connections without responses.
 *
 * @param {Engine} engine
 */
function connectTimeout(engine) {
  return async function () {
    const server = await lib.startTestServer(true);
    try {
      const conn = newConn(engine, {
        uri: `${scheme(engine)}://127.0.0.1:${server.port}`,
        connectTimeoutMillis: 300,
        reconnectMillis: 100,
      });
      const errors = [];
      conn.on(Events.Error, (err) => errors.push(err));
      conn.connect();
      assert.ok(await lib.waitFor(() => server.acceptTimes.length >= 2), 'should reconnect');
      assert.strictEqual(conn.status(), Status.Connecting);
      if (engine === gmq.amqp) {
        assert.ok(errors.some((e) => e instanceof GmqError && e.code === Errors.ConnectTimeout));
      }
      const times = server.acceptTimes;
      assert.ok(times[1] - times[0] >= 300, `timeout interval ${times[1] - times[0]}`);
    } finally {
      server.stop();
    }
  };
}

/**
 * Test reconnecting with a server that closes connections immediately.
 *
 * @param {Engine} engine
 */
function connectReconnect(engine) {
  return async function () {
    const server = await lib.startTestServer(false);
    try {
      const conn = newConn(engine, {
        uri: `${scheme(engine)}://127.0.0.1:${server.port}`,
        reconnectMillis: 200,
      });
      conn.connect();
      assert.ok(await lib.waitFor(() => server.acceptTimes.length >= 3), 'should reconnect');
      assert.strictEqual(conn.status(), Status.Connecting);
      const times = server.acceptTimes;
      assert.ok(times[2] - times[1] >= 150, `reconnect interval ${times[2] - times[1]}`);
    } finally {
      server.stop();
    }
  };
}

/**
 * Test connecting to IPv6 addresses.
 *
 * @param {Engine} engine
 */
function connectIPv6(engine) {
  return async function () {
    const conn = newConn(engine, { uri: `${scheme(engine)}://[::1]:${brokerPort(engine)}` });
    await conn.connectAsync(3000);
  };
}

/**
 * Test TLS connections with the test CA, skipping verification and the default CAs.
 *
 * @param {Engine} engine
 */
function connectTLS(engine) {
  return async function () {
    const uri = `${scheme(engine)}s://localhost:${brokerPort(engine, true)}`;
    let conn = newConn(engine, { uri, tlsOptions: { ca: lib.caCert() } });
    await conn.connectAsync(3000);

    conn = newConn(engine, { uri, tlsOptions: { rejectUnauthorized: false } });
    await conn.connectAsync(3000);

    const ipUri = `${scheme(engine)}s://127.0.0.1:${brokerPort(engine, true)}`;
    conn = newConn(engine, { uri: ipUri, tlsOptions: { ca: lib.caCert() } });
    await conn.connectAsync(3000);

    // The default CAs do not trust the test CA.
    conn = newConn(engine, { uri, reconnectMillis: 100 });
    await assert.rejects(conn.connectAsync(3000));
    assert.notStrictEqual(conn.status(), Status.Connected);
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
    await conn.connectAsync(3000);
    assert.strictEqual(conn.status(), Status.Connected);
    // Connected connections resolve immediately.
    await conn.connectAsync(1);
  };
}

/**
 * Test `connectAsync()` with errors and the timeout.
 *
 * @param {Engine} engine
 */
function connectAsyncError(engine) {
  return async function () {
    let conn = newConn(engine);
    await assert.rejects(conn.connectAsync(0));
    await assert.rejects(conn.connectAsync(1.5));
    await assert.rejects(conn.connectAsync('1'));

    // Connection refused.
    const server = await lib.startTestServer(false);
    const port = server.port;
    server.stop();
    await lib.sleep(100);
    conn = newConn(engine, {
      uri: `${scheme(engine)}://127.0.0.1:${port}`,
      reconnectMillis: 100,
    });
    await assert.rejects(conn.connectAsync(3000), (err) => {
      return !(err instanceof GmqError) || err.code !== Errors.ConnectTimeout;
    });

    // Timeout.
    const holdServer = await lib.startTestServer(true);
    try {
      conn = newConn(engine, {
        uri: `${scheme(engine)}://127.0.0.1:${holdServer.port}`,
        connectTimeoutMillis: 2000,
      });
      await assert.rejects(conn.connectAsync(300), (err) => {
        return err instanceof GmqError && err.code === Errors.ConnectTimeout;
      });
    } finally {
      holdServer.stop();
    }

    // Closed while connecting.
    conn = newConn(engine, { uri: `${scheme(engine)}://127.0.0.1:${port}` });
    const wait = conn.connectAsync(3000);
    await conn.close();
    await assert.rejects(wait, (err) => {
      return err instanceof GmqError && err.code === Errors.NotConnected;
    });
  };
}

/**
 * Test status events when the broker closes the connection.
 *
 * @param {Engine} engine
 */
function statusClosedByBroker(engine) {
  return async function () {
    const clientId = 'general-mq-kick';
    let conn;
    let existing = [];
    if (engine === gmq.amqp) {
      existing = await lib.rabbitmqConnectionNames();
      conn = newConn(engine, { reconnectMillis: 100 });
    } else {
      conn = newConn(engine, { clientId, reconnectMillis: 100 });
    }
    await conn.connectAsync(3000);

    const statuses = [];
    conn.on(Events.Status, (status) => statuses.push(status));
    conn.on(Events.Error, () => {});
    if (engine === gmq.amqp) {
      await lib.closeRabbitmqConnections(existing);
    } else {
      await lib.kickEmqxClient(clientId);
    }
    await lib.waitStatus(conn, (s) => s === Status.Connected, 5000);
    assert.deepStrictEqual(statuses, [Status.Disconnected, Status.Connecting, Status.Connected]);
  };
}

/**
 * Test `close()`.
 *
 * @param {Engine} engine
 */
function close(engine) {
  return async function () {
    const conn = newConn(engine);
    // Close a not-connected connection.
    await conn.close();
    assert.strictEqual(conn.status(), Status.Closed);

    await conn.connectAsync(3000);
    const statuses = [];
    conn.on(Events.Status, (status) => statuses.push(status));
    await conn.close();
    assert.strictEqual(conn.status(), Status.Closed);
    assert.deepStrictEqual(statuses, [Status.Closing, Status.Closed]);

    // Connect again after closing.
    await conn.connectAsync(3000);
  };
}

/**
 * Test `close()` for a closed connection.
 *
 * @param {Engine} engine
 */
function closeAfterClose(engine) {
  return async function () {
    const conn = newConn(engine);
    await conn.connectAsync(3000);
    await conn.close();
    let closedCount = 0;
    conn.on(Events.Status, () => closedCount++);
    await conn.close();
    assert.strictEqual(closedCount, 0);
  };
}

module.exports = {
  afterEach,
  newDefault,
  newZero,
  newWrongOpts,
  newWrongUri,
  properties,
  connectNoHandler,
  connectWithHandler,
  connectAfterConnect,
  connectTimeout,
  connectReconnect,
  connectIPv6,
  connectTLS,
  connectAsync,
  connectAsyncError,
  statusClosedByBroker,
  close,
  closeAfterClose,
};
