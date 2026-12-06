'use strict';

/**
 * The callback version of `api/http`. `Client.request()` takes the callback as the last argument.
 *
 * @module sylvia-iot-sdk/api/callback/http
 */

const { DataTypes } = require('general-mq').constants;

const http = require('../http');

/**
 * The HTTP client to request Sylvia-IoT APIs with callbacks. With this client, you do not need to
 * handle 401 refresh token flow.
 *
 * @class Client
 */
class Client extends http.Client {
  /**
   * Execute a Sylvia-IoT API request.
   *
   * @param {string} method
   * @param {string} apiPath The relative path (of the coremgr base) the API with query string.
   * @param {Object|Array} [body] The JSON body.
   * @param {function} callback
   *   @param {?Error} callback.err `Oauth2Error` for errors of the OAuth2 token API or `SdkError`
   *          for network errors.
   *   @param {number} callback.status
   *   @param {Object|Array|Buffer} callback.body
   * @throws {Error} Wrong arguments.
   */
  request(method, apiPath, body, callback) {
    if (typeof body === DataTypes.Function) {
      callback = body;
      body = undefined;
    }
    if (typeof callback !== DataTypes.Function) {
      throw Error('`callback` is not a function');
    }
    super.request(method, apiPath, body).then(
      (res) => callback(null, res.status, res.body),
      (err) => callback(err),
    );
  }
}

module.exports = {
  ApiError: http.ApiError,
  Client,
  DEF_CONNECT_TIMEOUT: http.DEF_CONNECT_TIMEOUT,
  DEF_READ_TIMEOUT: http.DEF_READ_TIMEOUT,
  Oauth2Error: http.Oauth2Error,
  newHttpAgent: http.newHttpAgent,
};
