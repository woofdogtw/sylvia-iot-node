'use strict';

const { request } = require('undici');

const { DataTypes } = require('general-mq').constants;

const { ErrorCode } = require('../api/constants');
const { newHttpAgent } = require('../api/http');
const { injectHttp } = require('../lib/otel');

/**
 * @typedef {Object} FullTokenInfo
 * @property {string} token The access token.
 * @property {Object} info
 *   @property {string} info.userId
 *   @property {string} info.account
 *   @property {Object} info.roles <string, boolean> pairs.
 *   @property {string} info.name
 *   @property {string} info.clientId
 *   @property {string[]} info.scopes
 */

/** The key of `req` to get `FullTokenInfo`. */
const TokenInfoKey = 'FullTokenInfo';

/**
 * Generate the Express authentication middleware. The `FullTokenInfo` is set to
 * `req[TokenInfoKey]`.
 *
 * The trace context of the active context is injected into headers of the API request.
 *
 * @param {string} authUri The token information API of `sylvia-iot-auth`. For example
 *        `http://localhost:1080/auth/api/v1/auth/tokeninfo`.
 * @param {Dispatcher} [agent] The `undici` dispatcher to request the API. Use `undefined` for the
 *        agent of `newHttpAgent()` with default options.
 * @returns {function} The Express middleware.
 * @throws {Error} Wrong arguments.
 */
function authMiddleware(authUri, agent) {
  if (!authUri || typeof authUri !== DataTypes.String) {
    throw Error('`authUri` is not a string');
  } else if (
    agent !== undefined &&
    agent !== null &&
    (typeof agent !== DataTypes.Object || typeof agent.dispatch !== DataTypes.Function)
  ) {
    throw Error('`agent` is not a dispatcher');
  }
  const dispatcher = agent || newHttpAgent();

  /**
   * @param {http.IncomingMessage} req
   * @param {http.ServerResponse} res
   * @param {function} next
   */
  return function (req, res, next) {
    // Node.js keeps the first one of duplicate Authorization headers, so check raw headers.
    const values = [];
    for (let i = 0; i < req.rawHeaders.length; i += 2) {
      if (req.rawHeaders[i].toLowerCase() === 'authorization') {
        values.push(req.rawHeaders[i + 1]);
      }
    }
    if (values.length > 1) {
      return void errorJson(res, 400, ErrorCode.Param, 'invalid multiple Authorization header');
    }
    let token = values.length === 1 ? values[0].trim() : '';
    if (token.length < 8 || token.substring(0, 7).toLowerCase() !== 'bearer ') {
      return void errorJson(res, 400, ErrorCode.Param, 'not bearer token');
    }
    token = token.substring(7).trim();

    const headers = { authorization: `Bearer ${token}` };
    injectHttp(headers);
    getTokenInfo(authUri, headers, dispatcher).then(
      ({ status, body }) => {
        if (status === 401) {
          return void res.status(401).json({ code: ErrorCode.Auth });
        } else if (status !== 200) {
          const message = `auth error with status code ${status}`;
          return void errorJson(res, 503, ErrorCode.IntMsg, message);
        }
        let info;
        try {
          info = JSON.parse(body).data;
        } catch (err) {
          return void errorJson(res, 503, ErrorCode.IntMsg, err.message);
        }
        if (!info || typeof info !== DataTypes.Object) {
          return void errorJson(res, 503, ErrorCode.IntMsg, 'invalid token information');
        }
        req[TokenInfoKey] = { token, info };
        next();
      },
      (err) => errorJson(res, 503, ErrorCode.Rsc, err.message),
    );
  };
}

/**
 * To request the token information API.
 *
 * @param {string} authUri
 * @param {Object} headers
 * @param {Dispatcher} dispatcher
 * @returns {Promise<{status: number, body: string}>}
 */
async function getTokenInfo(authUri, headers, dispatcher) {
  const res = await request(authUri, { method: 'GET', headers, dispatcher });
  const body = await res.body.text();
  return { status: res.statusCode, body };
}

/**
 * To respond the error.
 *
 * @param {http.ServerResponse} res
 * @param {number} status
 * @param {string} code
 * @param {string} message
 */
function errorJson(res, status, code, message) {
  res.status(status).json({ code, message });
}

module.exports = {
  TokenInfoKey,
  authMiddleware,
};
