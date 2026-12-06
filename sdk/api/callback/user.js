'use strict';

/**
 * The callback version of `api/user`.
 *
 * @module sylvia-iot-sdk/api/callback/user
 */

const { DataTypes } = require('general-mq').constants;

const user = require('../user');

/**
 * `GET /coremgr/api/v1/user`.
 *
 * @param {Client} client
 * @param {function} callback
 *   @param {?ApiError} callback.err
 *   @param {GetResData} callback.data
 * @throws {Error} Wrong arguments.
 */
function get(client, callback) {
  if (typeof callback !== DataTypes.Function) {
    throw Error('`callback` is not a function');
  }
  toCallback(user.get(client), callback);
}

/**
 * `PATCH /coremgr/api/v1/user`
 *
 * @param {Client} client
 * @param {PatchReqData} data
 * @param {function} callback
 *   @param {?ApiError} callback.err
 * @throws {Error} Wrong arguments.
 */
function update(client, data, callback) {
  if (typeof callback !== DataTypes.Function) {
    throw Error('`callback` is not a function');
  }
  toCallback(user.update(client, data), callback);
}

/**
 * @param {Promise} promise
 * @param {function} callback
 */
function toCallback(promise, callback) {
  promise.then(
    (data) => callback(null, data),
    (err) => callback(err),
  );
}

module.exports = {
  get,
  update,
};
