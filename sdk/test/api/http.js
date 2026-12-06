'use strict';

const assert = require('assert');
const { readFileSync } = require('fs');
const https = require('https');
const net = require('net');
const path = require('path');

const { trace } = require('@opentelemetry/api');
const { errors: undiciErrors, request } = require('undici');

const { SdkError } = require('general-mq');

const lib = require('../lib');

const CLIENT_AUTH_BASE = 'http://localhost:1080/auth';
const CLIENT_COREMGR_BASE = 'http://localhost:1080/coremgr';
const CLIENT_ID = 'private';
const CLIENT_SECRET = 'secret';

const CERT_DIR = path.join(__dirname, '..', '..', '..', '.github', 'workflows', 'files', 'certs');

/**
 * The variant of the API modules.
 *
 * @typedef {Object} Variant
 * @property {Object} http `api/http` or `api/callback/http`.
 * @property {Object} user `api/user` or `api/callback/user`.
 * @property {boolean} callback
 */

/**
 * To request with the client of the variant.
 *
 * @param {Variant} variant
 * @param {Client} client
 * @param {string} method
 * @param {string} apiPath
 * @param {Object} [body]
 * @returns {Promise<{status: number, body: *}>}
 */
function doRequest(variant, client, method, apiPath, body) {
  if (!variant.callback) {
    return client.request(method, apiPath, body);
  }
  return new Promise((resolve, reject) => {
    const cb = (err, status, resBody) => (err ? reject(err) : resolve({ status, body: resBody }));
    if (body === undefined) {
      client.request(method, apiPath, cb);
    } else {
      client.request(method, apiPath, body, cb);
    }
  });
}

/**
 * @param {Variant} variant
 * @param {Object} [opts]
 * @returns {Client}
 */
function newClient(variant, opts) {
  return new variant.http.Client({
    authBase: CLIENT_AUTH_BASE,
    coremgrBase: CLIENT_COREMGR_BASE,
    clientId: CLIENT_ID,
    clientSecret: CLIENT_SECRET,
    ...opts,
  });
}

/**
 * Test `new Client()`.
 *
 * @param {Variant} variant
 */
function testNew(variant) {
  return function () {
    assert.ok(newClient(variant));
    assert.ok(newClient(variant, { connectTimeoutMillis: 0, readTimeoutMillis: 0 }));
    assert.ok(newClient(variant, { connectTimeoutMillis: 1, tlsOptions: { ca: 'ca' } }));
  };
}

/**
 * Test `new Client()` with wrong options.
 *
 * @param {Variant} variant
 */
function testNewWrong(variant) {
  return function () {
    const { Client } = variant.http;
    const opts = {
      authBase: CLIENT_AUTH_BASE,
      coremgrBase: CLIENT_COREMGR_BASE,
      clientId: CLIENT_ID,
      clientSecret: CLIENT_SECRET,
    };
    assert.throws(() => new Client());
    assert.throws(() => new Client([]));
    for (const key of Object.keys(opts)) {
      assert.throws(() => new Client({ ...opts, [key]: undefined }), key);
      assert.throws(() => new Client({ ...opts, [key]: 1 }), key);
    }
    assert.throws(() => new Client({ ...opts, connectTimeoutMillis: -1 }));
    assert.throws(() => new Client({ ...opts, readTimeoutMillis: 1.5 }));
    assert.throws(() => new Client({ ...opts, tlsOptions: [] }));
    assert.throws(() => variant.http.newHttpAgent([]));
  };
}

/**
 * Test `request()` with sylvia-iot-core.
 *
 * @param {Variant} variant
 */
function testReq(variant) {
  return async function () {
    const client = newClient(variant);
    let res = await doRequest(variant, client, 'GET', '/api/v1/user');
    assert.strictEqual(res.status, 200);
    assert.ok(res.body.data);
    // Request twice to use in memory token.
    res = await doRequest(variant, client, 'GET', '/api/v1/user');
    assert.strictEqual(res.status, 200);

    // Wrong arguments.
    await assert.rejects(doRequest(variant, client, 1, '/'), /method/);
    await assert.rejects(doRequest(variant, client, 'GET', ''), /apiPath/);
    await assert.rejects(doRequest(variant, client, 'GET', '/', 1), /body/);
    if (variant.callback) {
      assert.throws(() => client.request('GET', '/'), /callback/);
      assert.throws(() => client.request('GET', '/', {}), /callback/);
    }
  };
}

/**
 * Test `request()` with errors.
 *
 * @param {Variant} variant
 */
function testReqErr(variant) {
  return async function () {
    for (const opts of [
      { authBase: 'http://localhost:1234' },
      { authBase: 'localhost' },
      { coremgrBase: 'http://localhost:1234' },
    ]) {
      const client = newClient(variant, opts);
      await assert.rejects(
        doRequest(variant, client, 'GET', '/api/v1/user'),
        (err) => err instanceof SdkError,
        JSON.stringify(opts),
      );
    }

    const client = newClient(variant, { clientId: 'error' });
    await assert.rejects(doRequest(variant, client, 'GET', '/api/v1/user'), (err) => {
      assert.ok(err instanceof variant.http.Oauth2Error, `${err}`);
      assert.ok(err.error);
      assert.ok(err.message.includes(err.error));
      return true;
    });
  };
}

/**
 * Test `request()` with a mock server for the token flow, errors and trace context.
 *
 * @param {Variant} variant
 */
function testReqMock(variant) {
  return async function () {
    const mock = { tokens: 0, unauthorized: 0, traceparents: [], contentTypes: [], auths: [] };
    const server = await lib.startServer((req, res) => {
      if (req.headers.traceparent) {
        mock.traceparents.push(req.headers.traceparent);
      }
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        if (req.url === '/auth/oauth2/token') {
          mock.auths.push(req.headers.authorization);
          const expect = `Basic ${Buffer.from('i+d%3A:secret').toString('base64')}`;
          if (req.headers.authorization !== expect) {
            res.writeHead(401, { 'Content-Type': 'application/json' });
            return void res.end('{"error":"invalid_client","error_message":"message"}');
          }
          mock.tokens++;
          return void res.end(`{"access_token":"token${mock.tokens}"}`);
        } else if (req.url === '/coremgr/api/v1/user') {
          mock.contentTypes.push(req.headers['content-type'] || '');
          if (mock.unauthorized > 0 || !`${req.headers.authorization}`.startsWith('Bearer token')) {
            mock.unauthorized--;
            res.writeHead(401);
            return void res.end();
          }
          if (req.method === 'PATCH') {
            res.writeHead(200);
            return void res.end(Buffer.concat(chunks));
          }
          res.writeHead(204);
          return void res.end();
        }
        res.writeHead(404);
        res.end('not found');
      });
    });
    try {
      const opts = {
        authBase: `${server.url}/auth`,
        coremgrBase: `${server.url}/coremgr`,
        clientId: 'i d:',
        clientSecret: 'secret',
      };
      let client = newClient(variant, opts);

      // Get the token and retry once for 401.
      let res = await doRequest(variant, client, 'GET', '/api/v1/user');
      assert.strictEqual(res.status, 204);
      assert.ok(Buffer.isBuffer(res.body) && res.body.length === 0);
      mock.unauthorized = 1;
      res = await doRequest(variant, client, 'PATCH', '/api/v1/user', { key: 'value' });
      assert.strictEqual(res.status, 200);
      assert.deepStrictEqual(res.body, { key: 'value' });
      assert.strictEqual(mock.tokens, 2);
      assert.deepStrictEqual(mock.contentTypes, ['', 'application/json', 'application/json']);
      mock.unauthorized = 2;
      res = await doRequest(variant, client, 'GET', '/api/v1/user');
      assert.strictEqual(res.status, 401);

      // Non-JSON bodies.
      res = await doRequest(variant, client, 'GET', '/unknown');
      assert.strictEqual(res.status, 404);
      assert.strictEqual(res.body.toString(), 'not found');

      // Concurrent requests share the token request.
      client = newClient(variant, opts);
      const tokens = mock.tokens;
      await Promise.all([...Array(5)].map(() => doRequest(variant, client, 'GET', '/api/v1/user')));
      assert.strictEqual(mock.tokens, tokens + 1);

      // Invalid methods.
      await assert.rejects(doRequest(variant, client, 'BAD METHOD', '/api/v1/user'));

      // Trace context.
      mock.traceparents.splice(0);
      const { provider } = lib.setupTracing();
      try {
        client = newClient(variant, opts);
        const tracer = provider.getTracer('test');
        let traceId;
        await tracer.startActiveSpan('test', async (span) => {
          traceId = span.spanContext().traceId;
          res = await doRequest(variant, client, 'GET', '/api/v1/user');
          span.end();
        });
        assert.strictEqual(res.status, 204);
        assert.strictEqual(mock.traceparents.length, 2); // token and API.
        for (const tp of mock.traceparents) {
          assert.strictEqual(lib.traceIdOf(tp), traceId);
        }
        // No trace context without spans.
        await doRequest(variant, client, 'GET', '/api/v1/user');
        assert.strictEqual(mock.traceparents.length, 2);
        assert.strictEqual(trace.getActiveSpan(), undefined);
      } finally {
        lib.resetTracing();
      }

      // OAuth2 errors.
      client = newClient(variant, { ...opts, clientSecret: 'wrong' });
      await assert.rejects(doRequest(variant, client, 'GET', '/api/v1/user'), (err) => {
        assert.ok(err instanceof variant.http.Oauth2Error);
        assert.strictEqual(err.error, 'invalid_client');
        assert.strictEqual(err.errorMessage, 'message');
        return true;
      });
    } finally {
      await server.close();
    }

    // Invalid token responses.
    for (const body of ['{', '{"access_token":1}']) {
      const invalid = await lib.startServer((req, res) => {
        res.writeHead(req.url === '/auth/oauth2/token' && body === '{' ? 400 : 200);
        res.end(body);
      });
      try {
        const client = newClient(variant, {
          authBase: `${invalid.url}/auth`,
          coremgrBase: `${invalid.url}/coremgr`,
        });
        await assert.rejects(
          doRequest(variant, client, 'GET', '/api/v1/user'),
          (err) => err instanceof SdkError && !(err instanceof variant.http.Oauth2Error),
        );
      } finally {
        await invalid.close();
      }
    }
  };
}

/**
 * Test the connection timeout and the idle read timeout of `newHttpAgent()`.
 *
 * @param {Variant} variant
 */
function testAgentTimeout(variant) {
  return async function () {
    // undici timers have about one second resolution.
    const timeout = 1000;
    const server = await lib.startServer(async (req, res) => {
      switch (req.url) {
        case '/header':
          // Wait longer than the timeout before sending headers.
          await lib.sleep(3 * timeout);
          res.writeHead(200);
          return void res.end();
        case '/body':
          // Wait longer than the timeout between two writes.
          res.write('a');
          await lib.sleep(3 * timeout);
          return void res.end('b');
        case '/slow':
          // The total time is longer than the timeout but each interval is shorter.
          for (let i = 0; i < 5; i++) {
            res.write('a');
            await lib.sleep(timeout / 4);
          }
          return void res.end();
      }
    });
    try {
      const dispatcher = variant.http.newHttpAgent({
        connectTimeoutMillis: timeout,
        readTimeoutMillis: timeout,
      });

      await assert.rejects(
        request(`${server.url}/header`, { dispatcher }),
        undiciErrors.HeadersTimeoutError,
      );
      let res = await request(`${server.url}/body`, { dispatcher });
      await assert.rejects(res.body.text(), undiciErrors.BodyTimeoutError);
      res = await request(`${server.url}/slow`, { dispatcher });
      assert.strictEqual(await res.body.text(), 'aaaaa');

      // Connection errors.
      const port = await new Promise((resolve) => {
        const s = net.createServer();
        s.listen(0, '127.0.0.1', () => {
          const p = s.address().port;
          s.close(() => resolve(p));
        });
      });
      await assert.rejects(request(`http://127.0.0.1:${port}`, { dispatcher }));
      // The connection timeout with a non-routable address.
      const start = Date.now();
      await assert.rejects(
        request('http://10.255.255.1', { dispatcher }),
        (err) =>
          err instanceof undiciErrors.ConnectTimeoutError ||
          ['ENETUNREACH', 'EHOSTUNREACH'].includes(err.code),
      );
      assert.ok(Date.now() - start < 5000);

      // Default values.
      res = await request(`${server.url}/slow`, { dispatcher: variant.http.newHttpAgent() });
      await res.body.text();

      // The client with timeouts.
      const client = newClient(variant, {
        authBase: `${server.url}/header`,
        readTimeoutMillis: timeout,
      });
      await assert.rejects(
        doRequest(variant, client, 'GET', '/'),
        (err) => err instanceof SdkError && err.cause instanceof undiciErrors.HeadersTimeoutError,
      );
    } finally {
      await server.close();
    }
  };
}

/**
 * Test `newHttpAgent()` and `Client` with TLS options.
 *
 * @param {Variant} variant
 */
function testAgentTls(variant) {
  return async function () {
    const server = https.createServer(
      {
        cert: readFileSync(path.join(CERT_DIR, 'server.crt')),
        key: readFileSync(path.join(CERT_DIR, 'server.key')),
      },
      (_req, res) => {
        res.writeHead(204);
        res.end();
      },
    );
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const url = `https://localhost:${server.address().port}`;
    try {
      // Not trusted.
      await assert.rejects(request(url, { dispatcher: variant.http.newHttpAgent() }), (err) =>
        /certificate/i.test(`${err.message} ${err.code}`),
      );

      // Trusted.
      const tlsOptions = { ca: readFileSync(path.join(CERT_DIR, 'ca.crt')) };
      const res = await request(url, { dispatcher: variant.http.newHttpAgent({ tlsOptions }) });
      await res.body.dump();
      assert.strictEqual(res.statusCode, 204);

      const client = newClient(variant, { authBase: url, coremgrBase: url, tlsOptions });
      // The token response is not JSON, so the TLS connection is established.
      await assert.rejects(doRequest(variant, client, 'GET', '/'), /invalid token response/);
    } finally {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    }
  };
}

module.exports = {
  doRequest,
  newClient,
  testAgentTimeout,
  testAgentTls,
  testNew,
  testNewWrong,
  testReq,
  testReqErr,
  testReqMock,
};
