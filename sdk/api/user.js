'use strict';

const { DataTypes } = require('general-mq').constants;

const { ErrorCode, HttpMethod } = require('./constants');
const { ApiError, Client } = require('./http');

/**
 * @typedef {Object} GetResData
 * @property {string} [userId]
 * @property {string} account
 * @property {Date} createdAt
 * @property {Date} modifiedAt
 * @property {Date} [verifiedAt]
 * @property {Object} roles  <string, boolean> pairs.
 * @property {string} name
 * @property {Object} info
 */

/**
 * @typedef {Object} PatchReqData
 * @property {string} [password] Empty will not change the original setting.
 * @property {string} [name] The display name. `undefined` will not change the setting. Empty
 *           string overwrites the original setting.
 * @property {Object} [info] `undefined` will not change the original setting.
 */

/**
 * `GET /coremgr/api/v1/user`.
 *
 * @async
 * @param {Client} client
 * @returns {Promise<GetResData>}
 * @throws {Error} Wrong arguments.
 * @throws {ApiError} `err_rsc` for request errors, `err_unknown` for invalid responses, or the
 *         error response of the API.
 */
async function get(client) {
  if (!(client instanceof Client)) {
    throw Error('`client` is not a Client');
  }

  const body = await doRequest(client, HttpMethod.Get, '/api/v1/user', undefined, 200);
  const data = body && body.data;
  if (!data || typeof data !== DataTypes.Object) {
    throw new ApiError(ErrorCode.Unknown, 'invalid response without data');
  }
  data.createdAt = parseTime(data.createdAt);
  data.modifiedAt = parseTime(data.modifiedAt);
  if (data.verifiedAt) {
    data.verifiedAt = parseTime(data.verifiedAt);
  }
  return data;
}

/**
 * `PATCH /coremgr/api/v1/user`
 *
 * @async
 * @param {Client} client
 * @param {PatchReqData} data
 * @returns {Promise<void>}
 * @throws {Error} Wrong arguments.
 * @throws {ApiError} `err_rsc` for request errors, `err_unknown` for invalid responses, or the
 *         error response of the API.
 */
async function update(client, data) {
  if (!(client instanceof Client)) {
    throw Error('`client` is not a Client');
  } else if (!data || typeof data !== DataTypes.Object || Array.isArray(data)) {
    throw Error('`data` is not an object');
  }

  await doRequest(client, HttpMethod.Patch, '/api/v1/user', { data }, 204);
}

/**
 * To do the request and convert errors to `ApiError`. This uses `Client.prototype.request` so the
 * callback client also works.
 *
 * @param {Client} client
 * @param {string} method
 * @param {string} apiPath
 * @param {Object} [body]
 * @param {number} expectStatus
 * @returns {Promise<Object|Array|Buffer>} The response body.
 * @throws {ApiError}
 */
async function doRequest(client, method, apiPath, body, expectStatus) {
  let res;
  try {
    res = await Client.prototype.request.call(client, method, apiPath, body);
  } catch (err) {
    throw new ApiError(ErrorCode.Rsc, err.message, { cause: err });
  }
  if (res.status === expectStatus) {
    return res.body;
  } else if (res.body && typeof res.body.code === DataTypes.String) {
    throw new ApiError(res.body.code, res.body.message);
  }
  throw new ApiError(ErrorCode.Unknown, `unexpected response with status ${res.status}`);
}

/**
 * @param {string} value
 * @returns {Date}
 * @throws {ApiError}
 */
function parseTime(value) {
  const time = new Date(value);
  if (typeof value !== DataTypes.String || Number.isNaN(time.getTime())) {
    throw new ApiError(ErrorCode.Unknown, `invalid time ${value}`);
  }
  return time;
}

module.exports = {
  get,
  update,
};
