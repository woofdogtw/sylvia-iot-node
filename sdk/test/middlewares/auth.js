'use strict';

const assert = require('assert');
const { createHash, randomBytes } = require('crypto');

const express = require('express');
const supertest = require('supertest');

const { newHttpAgent } = require('../../api/http');
const auth = require('../../middlewares/auth');
const lib = require('../lib');

// Pre-registered user/client in sylvia-iot-auth.
const USER_ID = 'admin';
const ACCOUNT = 'admin';
const PASSWORD = 'admin';
const CLIENT = 'public';
const REDIRECT = 'http://localhost:1080/auth/oauth2/redirect';

// API information.
const AUTH_URI = 'http://localhost:1080/auth/api/v1/auth/tokeninfo';
const AUTH_URI_BASE = 'http://localhost:1080/auth/oauth2';

let accessToken;

async function beforeAll() {
  accessToken = await login();
}

/**
 * To create the Express app with the middleware.
 *
 * @param {string} authUri
 * @param {Dispatcher} [agent]
 * @param {function} [handler]
 * @returns {express.Express}
 */
function newApp(authUri, agent, handler) {
  const app = express();
  app.get(
    '/',
    auth.authMiddleware(authUri, agent),
    handler || ((_req, res) => res.status(204).end()),
  );
  return app;
}

/**
 * To call the middleware with raw headers directly, because Node.js HTTP servers reject requests
 * with duplicate Authorization headers before the middleware (proxies may not).
 *
 * @param {string[]} rawHeaders
 * @returns {{status: number, body: Object}}
 */
function rawRequest(rawHeaders) {
  const result = {};
  const res = {
    status(code) {
      result.status = code;
      return this;
    },
    json(body) {
      result.body = body;
    },
  };
  auth.authMiddleware(AUTH_URI)({ rawHeaders, headers: {} }, res, () => {
    throw Error('next() should not be called');
  });
  return result;
}

async function test200() {
  let tokenInfo;
  const app = newApp(AUTH_URI, undefined, (req, res) => {
    tokenInfo = req[auth.TokenInfoKey];
    res.status(204).end();
  });

  const res = await supertest(app).get('/').set('Authorization', `  bearer ${accessToken}  `);
  assert.strictEqual(res.status, 204, `status ${res.status}, body: ${JSON.stringify(res.body)}`);
  assert.ok(tokenInfo);
  assert.strictEqual(tokenInfo.token, accessToken);
  assert.strictEqual(tokenInfo.info.userId, USER_ID);
  assert.strictEqual(tokenInfo.info.account, ACCOUNT);
  assert.strictEqual(tokenInfo.info.clientId, CLIENT);
}

async function test400() {
  const app = newApp(AUTH_URI);

  for (const value of [undefined, '', ' ', 'Basic 123', 'Bearer ']) {
    const req = supertest(app).get('/');
    if (value !== undefined) {
      req.set('Authorization', value);
    }
    const res = await req;
    assert.strictEqual(res.status, 400, `[${value}] status ${res.status}`);
    assert.strictEqual(res.body.code, 'err_param');
  }

  const res = rawRequest(['Authorization', 'Bearer token1', 'authorization', 'Bearer token2']);
  assert.strictEqual(res.status, 400);
  assert.deepStrictEqual(res.body, {
    code: 'err_param',
    message: 'invalid multiple Authorization header',
  });
}

async function test401() {
  const res = await supertest(newApp(AUTH_URI)).get('/').set('Authorization', 'Bearer test');
  assert.strictEqual(res.status, 401, `status ${res.status}, body: ${JSON.stringify(res.body)}`);
  assert.deepStrictEqual(res.body, { code: 'err_auth' });
}

async function test503() {
  const app = newApp('http://localhost:10811');
  const res = await supertest(app).get('/').set('Authorization', 'Bearer test');
  assert.strictEqual(res.status, 503, `status ${res.status}, body: ${JSON.stringify(res.body)}`);
  assert.strictEqual(res.body.code, 'err_rsc');
}

async function testWrongArgs() {
  assert.throws(() => auth.authMiddleware());
  assert.throws(() => auth.authMiddleware(AUTH_URI, {}));
  assert.ok(auth.authMiddleware(AUTH_URI, null));
}

/**
 * Test with a mock auth server for errors, the custom agent and the trace context.
 */
async function testMock() {
  const traceparents = [];
  const server = await lib.startServer((req, res) => {
    if (req.headers.traceparent) {
      traceparents.push(req.headers.traceparent);
    }
    switch (req.headers.authorization) {
      case 'Bearer token':
        return void res.end(
          JSON.stringify({
            data: {
              userId: 'user',
              account: 'account',
              roles: { admin: true },
              name: 'name',
              clientId: 'client',
              scopes: [],
            },
          }),
        );
      case 'Bearer invalid':
        return void res.end('{');
      case 'Bearer nodata':
        return void res.end('{}');
      case 'Bearer error':
        res.writeHead(500);
        return void res.end();
      case 'Bearer body':
        res.writeHead(200, { 'Content-Length': '10' });
        res.write('{');
        return void res.destroy();
      default:
        res.writeHead(401);
        res.end();
    }
  });
  const { provider } = lib.setupTracing();
  try {
    let tokenInfo;
    const app = newApp(
      `${server.url}/tokeninfo`,
      newHttpAgent({ readTimeoutMillis: 1000 }),
      (req, res) => {
        tokenInfo = req[auth.TokenInfoKey];
        res.status(204).end();
      },
    );

    // The trace context is injected in the span of the request.
    app.use((req, _res, next) => next());
    const tracer = provider.getTracer('test');
    const traced = express();
    let traceId;
    traced.use((req, res, next) => {
      tracer.startActiveSpan('request', (span) => {
        traceId = span.spanContext().traceId;
        res.on('finish', () => span.end());
        next();
      });
    });
    traced.use(app);
    let res = await supertest(traced).get('/').set('Authorization', 'Bearer token');
    assert.strictEqual(res.status, 204);
    assert.strictEqual(tokenInfo.token, 'token');
    assert.deepStrictEqual(tokenInfo.info.roles, { admin: true });
    assert.strictEqual(traceparents.length, 1);
    assert.strictEqual(lib.traceIdOf(traceparents[0]), traceId);

    // No trace context without spans.
    res = await supertest(app).get('/').set('Authorization', 'Bearer token');
    assert.strictEqual(res.status, 204);
    assert.strictEqual(traceparents.length, 1);

    for (const [token, status, code] of [
      ['invalid', 503, 'err_int_msg'],
      ['nodata', 503, 'err_int_msg'],
      ['error', 503, 'err_int_msg'],
      ['body', 503, 'err_rsc'],
      ['other', 401, 'err_auth'],
    ]) {
      res = await supertest(app).get('/').set('Authorization', `Bearer ${token}`);
      assert.strictEqual(res.status, status, token);
      assert.strictEqual(res.body.code, code, token);
    }
  } finally {
    lib.resetTracing();
    await server.close();
  }
}

/**
 * To send the form request without following redirects.
 *
 * @param {string} uri
 * @param {Object} form
 * @returns {Promise<Response>}
 */
async function postForm(uri, form) {
  return await fetch(uri, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded', Accept: 'application/json' },
    body: new URLSearchParams(form).toString(),
    redirect: 'manual',
  });
}

/**
 * To get the query parameter of the `Location` header.
 *
 * @param {Response} res
 * @param {string} name
 * @returns {string}
 */
function locationParam(res, name) {
  const location = res.headers.get('location');
  assert.ok(location, 'no location');
  return new URL(location, 'http://localhost').searchParams.get(name);
}

/**
 * Log in sylvia-iot-auth and get the access token with PKCE.
 *
 * Reference: https://woofdogtw.github.io/sylvia-iot-core/dev/oauth2.html#using-curl
 *
 * @returns {Promise<string>}
 */
async function login() {
  const codeVerifier = randomBytes(32).toString('base64url');
  const codeChallenge = createHash('sha256').update(codeVerifier).digest('base64url');

  // POST /login
  const state = new URLSearchParams({
    response_type: 'code',
    client_id: CLIENT,
    redirect_uri: REDIRECT,
    code_challenge: codeChallenge,
    code_challenge_method: 'S256',
  }).toString();
  let res = await postForm(`${AUTH_URI_BASE}/login`, {
    state,
    account: ACCOUNT,
    password: PASSWORD,
  });
  assert.strictEqual(res.status, 302, `POST /login: ${await res.text()}`);
  const sessionId = locationParam(res, 'session_id');
  assert.ok(sessionId, 'POST /login without session_id');

  // POST /authorize
  res = await postForm(`${AUTH_URI_BASE}/authorize`, {
    response_type: 'code',
    client_id: CLIENT,
    redirect_uri: REDIRECT,
    allow: 'yes',
    session_id: sessionId,
    code_challenge: codeChallenge,
    code_challenge_method: 'S256',
  });
  assert.strictEqual(res.status, 302, `POST /authorize: ${await res.text()}`);
  const code = locationParam(res, 'code');
  assert.ok(code, 'POST /authorize without code');

  // POST /token
  res = await postForm(`${AUTH_URI_BASE}/token`, {
    grant_type: 'authorization_code',
    code,
    client_id: CLIENT,
    redirect_uri: REDIRECT,
    code_verifier: codeVerifier,
  });
  const body = await res.text();
  assert.strictEqual(res.status, 200, `POST /token: ${body}`);
  const token = JSON.parse(body).access_token;
  assert.ok(token, 'POST /token without access token');
  return token;
}

module.exports = {
  beforeAll,
  test200,
  test400,
  test401,
  test503,
  testMock,
  testWrongArgs,
};
