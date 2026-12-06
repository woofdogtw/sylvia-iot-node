'use strict';

const assert = require('assert');

const { ErrorCode } = require('../../api/constants');
const lib = require('../lib');
const { newClient } = require('./http');

/**
 * To call `user.get()` of the variant.
 *
 * @param {Variant} variant
 * @param {Client} client
 * @returns {Promise<GetResData>}
 */
function userGet(variant, client) {
  if (!variant.callback) {
    return variant.user.get(client);
  }
  return new Promise((resolve, reject) => {
    variant.user.get(client, (err, data) => (err ? reject(err) : resolve(data)));
  });
}

/**
 * To call `user.update()` of the variant.
 *
 * @param {Variant} variant
 * @param {Client} client
 * @param {PatchReqData} data
 * @returns {Promise<void>}
 */
function userUpdate(variant, client, data) {
  if (!variant.callback) {
    return variant.user.update(client, data);
  }
  return new Promise((resolve, reject) => {
    variant.user.update(client, data, (err) => (err ? reject(err) : resolve()));
  });
}

/**
 * @param {Variant} variant
 * @param {string} code
 * @returns {function(Error): boolean}
 */
function isApiError(variant, code) {
  return (err) => {
    assert.ok(err instanceof variant.http.ApiError, `${err}`);
    assert.strictEqual(err.code, code, err.message);
    return true;
  };
}

/**
 * Test `get()`.
 *
 * @param {Variant} variant
 */
function testGet(variant) {
  return async function () {
    const user = await userGet(variant, newClient(variant));
    assert.strictEqual(user.account, 'admin');
    assert.ok(user.createdAt instanceof Date);
    assert.ok(user.modifiedAt instanceof Date);
  };
}

/**
 * Test `get()` with errors.
 *
 * @param {Variant} variant
 */
function testGetErr(variant) {
  return async function () {
    const client = newClient(variant, { clientId: 'error' });
    await assert.rejects(userGet(variant, client), isApiError(variant, ErrorCode.Rsc));

    await assert.rejects(userGet(variant, {}), /not a Client/);
    if (variant.callback) {
      assert.throws(() => variant.user.get(client));
    }
  };
}

/**
 * Test `update()`.
 *
 * @param {Variant} variant
 */
function testUpdate(variant) {
  return async function () {
    const client = newClient(variant);
    await userUpdate(variant, client, { name: 'new name' });
    const user = await userGet(variant, client);
    assert.strictEqual(user.name, 'new name');
  };
}

/**
 * Test `update()` with errors.
 *
 * @param {Variant} variant
 */
function testUpdateErr(variant) {
  return async function () {
    const client = newClient(variant);
    await assert.rejects(userUpdate(variant, client, {}), isApiError(variant, ErrorCode.Param));

    await assert.rejects(userUpdate(variant, client, []), /not an object/);
    await assert.rejects(userUpdate(variant, {}, {}), /not a Client/);
    if (variant.callback) {
      assert.throws(() => variant.user.update(client, {}));
    }
  };
}

/**
 * Test `get()` and `update()` with a mock server for invalid responses.
 *
 * @param {Variant} variant
 */
function testMock(variant) {
  return async function () {
    let status = 200;
    let body = '';
    const server = await lib.startServer((req, res) => {
      if (req.url === '/auth/oauth2/token') {
        return void res.end('{"access_token":"token"}');
      }
      res.writeHead(status);
      res.end(body);
    });
    try {
      const client = newClient(variant, {
        authBase: `${server.url}/auth`,
        coremgrBase: `${server.url}/coremgr`,
      });

      // Valid user data with the verified time.
      const t = '2026-12-06T01:02:03.456Z';
      const user = (c, m, v) =>
        JSON.stringify({
          data: {
            userId: 'id',
            account: 'account',
            createdAt: c,
            modifiedAt: m,
            verifiedAt: v,
            roles: {},
            name: 'name',
            info: {},
          },
        });
      body = user(t, t, t);
      const data = await userGet(variant, client);
      assert.strictEqual(data.userId, 'id');
      assert.strictEqual(data.verifiedAt.getTime(), data.createdAt.getTime());
      assert.strictEqual(data.createdAt.toISOString(), t);

      // Error responses.
      status = 400;
      body = '{"code":"err_param","message":"message"}';
      await assert.rejects(userGet(variant, client), (err) => {
        isApiError(variant, ErrorCode.Param)(err);
        assert.strictEqual(err.message, 'message');
        return true;
      });
      await assert.rejects(userUpdate(variant, client, {}), isApiError(variant, ErrorCode.Param));

      // Invalid error responses.
      body = '{';
      await assert.rejects(userGet(variant, client), isApiError(variant, ErrorCode.Unknown));
      await assert.rejects(userUpdate(variant, client, {}), isApiError(variant, ErrorCode.Unknown));

      // Invalid user data.
      status = 200;
      for (const b of ['{', '{}', user('time', t, t), user(t, 'time', t), user(t, t, 'time')]) {
        body = b;
        await assert.rejects(userGet(variant, client), isApiError(variant, ErrorCode.Unknown), b);
      }
    } finally {
      await server.close();
    }

    // Request errors.
    const client = newClient(variant, { coremgrBase: 'http://localhost:1234' });
    await assert.rejects(userUpdate(variant, client, {}), isApiError(variant, ErrorCode.Rsc));
  };
}

module.exports = {
  testGet,
  testGetErr,
  testMock,
  testUpdate,
  testUpdateErr,
};
