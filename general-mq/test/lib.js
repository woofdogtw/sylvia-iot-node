'use strict';

const assert = require('assert');
const { readFileSync } = require('fs');
const net = require('net');
const path = require('path');

const { Events } = require('../lib/constants');

/** The directory of the test certificates. */
const CERT_DIR = path.join(__dirname, '..', '..', '.github', 'workflows', 'files', 'certs');
/** RabbitMQ management API. */
const RABBITMQ_API = 'http://localhost:15672/api';
const RABBITMQ_AUTH = `Basic ${Buffer.from('guest:guest').toString('base64')}`;
/** EMQX management API. */
const EMQX_API = 'http://localhost:18083/api/v5';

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
 * @param {number} [timeoutMillis=3000]
 * @returns {Promise<boolean>} `false` for timeout.
 */
async function waitFor(cond, timeoutMillis = 3000) {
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
 * To wait for the status event that matches the condition.
 *
 * @param {EventEmitter} emitter
 * @param {function(Status): boolean} cond
 * @param {number} [timeoutMillis=3000]
 * @returns {Promise<void>}
 */
function waitStatus(emitter, cond, timeoutMillis = 3000) {
  return new Promise((resolve, reject) => {
    const onStatus = (status) => {
      if (cond(status)) {
        clearTimeout(timer);
        emitter.removeListener(Events.Status, onStatus);
        resolve();
      }
    };
    const timer = setTimeout(() => {
      emitter.removeListener(Events.Status, onStatus);
      reject(Error('wait status timeout'));
    }, timeoutMillis);
    emitter.on(Events.Status, onStatus);
  });
}

/**
 * The CA certificate of the test brokers.
 *
 * @returns {Buffer}
 */
function caCert() {
  return readFileSync(path.join(CERT_DIR, 'ca.crt'));
}

/**
 * To start a TCP server. `hold` keeps accepted connections open, otherwise they are closed
 * immediately.
 *
 * @param {boolean} hold
 * @returns {Promise<{port: number, acceptTimes: number[], stop: function}>}
 */
async function startTestServer(hold) {
  const sockets = [];
  const acceptTimes = [];
  const server = net.createServer((socket) => {
    acceptTimes.push(Date.now());
    socket.on('error', () => {});
    if (hold) {
      sockets.push(socket);
    } else {
      socket.destroy();
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    port: server.address().port,
    acceptTimes,
    stop: () => {
      server.close();
      for (const socket of sockets) {
        socket.destroy();
      }
    },
  };
}

/**
 * To start a TCP proxy to the local port. `drop()` closes current connections to simulate network
 * failures, and the proxy keeps accepting new connections.
 *
 * @param {number} targetPort
 * @returns {Promise<{port: number, drop: function, stop: function}>}
 */
async function startProxy(targetPort) {
  const sockets = new Set();
  const server = net.createServer((client) => {
    const target = net.connect(targetPort, '127.0.0.1');
    for (const [a, b] of [
      [client, target],
      [target, client],
    ]) {
      sockets.add(a);
      a.on('error', () => {});
      a.on('close', () => {
        sockets.delete(a);
        b.destroy();
      });
      a.pipe(b);
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const drop = () => {
    for (const socket of sockets) {
      socket.destroy();
    }
  };
  return {
    port: server.address().port,
    drop,
    stop: () => {
      server.close();
      drop();
    },
  };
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
 * To create or replace a RabbitMQ resource (`queues` or `exchanges`).
 *
 * @param {string} kind
 * @param {string} name
 * @param {Object} body
 */
async function putRabbitmqRsc(kind, name, body) {
  const res = await rabbitmqApi('PUT', `/${kind}/%2f/${encodeURIComponent(name)}`, body);
  assert.ok(res.status < 300, `PUT ${kind} ${name} status ${res.status}`);
}

/**
 * To delete a RabbitMQ resource (`queues` or `exchanges`).
 *
 * @param {string} kind
 * @param {string} name
 */
async function deleteRabbitmqRsc(kind, name) {
  await rabbitmqApi('DELETE', `/${kind}/%2f/${encodeURIComponent(name)}`);
}

/**
 * To get names of current RabbitMQ connections.
 *
 * @returns {Promise<string[]>}
 */
async function rabbitmqConnectionNames() {
  const res = await rabbitmqApi('GET', '/connections');
  assert.strictEqual(res.status, 200);
  return (await res.json()).map((c) => c.name);
}

/**
 * To close RabbitMQ connections that are not in `existing` by the broker. Other clients (such as
 * sylvia-iot-core) may connect to the same broker, so connections of other clients are kept. The
 * management API lists new connections after the statistics are updated, so wait for them.
 *
 * @param {string[]} existing
 */
async function closeRabbitmqConnections(existing) {
  let names = [];
  for (let retry = 100; retry > 0 && names.length === 0; retry--) {
    await sleep(100);
    names = (await rabbitmqConnectionNames()).filter((n) => !existing.includes(n));
  }
  assert.ok(names.length > 0, 'no new RabbitMQ connections');
  for (const name of names) {
    await rabbitmqApi('DELETE', `/connections/${encodeURIComponent(name)}`);
  }
}

/**
 * To remove all RabbitMQ queues except `amq.*`.
 */
async function removeRabbitmqQueues() {
  const res = await rabbitmqApi('GET', '/queues/%2f');
  assert.strictEqual(res.status, 200, `get queues with status ${res.status}`);
  const queues = (await res.json()).filter((q) => !q.name.startsWith('amq.'));
  for (const q of queues) {
    const res = await rabbitmqApi('DELETE', `/queues/%2f/${encodeURIComponent(q.name)}`);
    if (res.status !== 204 && res.status !== 404) {
      throw Error(`delete queue ${q.name} with status ${res.status}`);
    }
  }
}

/**
 * To kick the MQTT client by the EMQX management API.
 *
 * @param {string} clientId
 */
async function kickEmqxClient(clientId) {
  let res = await fetch(`${EMQX_API}/login`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username: 'admin', password: 'public' }),
  });
  assert.strictEqual(res.status, 200, 'EMQX login');
  const { token } = await res.json();
  res = await fetch(`${EMQX_API}/clients/${encodeURIComponent(clientId)}`, {
    method: 'DELETE',
    headers: { Authorization: `Bearer ${token}` },
  });
  assert.strictEqual(res.status, 204, `kick EMQX client ${clientId}`);
}

module.exports = {
  caCert,
  closeRabbitmqConnections,
  deleteRabbitmqRsc,
  kickEmqxClient,
  putRabbitmqRsc,
  rabbitmqConnectionNames,
  removeRabbitmqQueues,
  sleep,
  startProxy,
  startTestServer,
  waitFor,
  waitStatus,
};
