'use strict';

const { Agent, request } = require('undici');

const { SdkError } = require('general-mq');
const { DataTypes } = require('general-mq').constants;

const { injectHttp } = require('../lib/otel');

/** Default connection timeout in milliseconds. */
const DEF_CONNECT_TIMEOUT = 10000;
/** Default read timeout in milliseconds. */
const DEF_READ_TIMEOUT = 30000;

/**
 * Options of `newHttpAgent()`.
 *
 * @typedef {Object} HttpAgentOptions
 * @property {number} [connectTimeoutMillis=10000] Connection timeout in milliseconds. This is
 *           applied to both the TCP connection and the TLS handshake. Zero uses the default value.
 * @property {number} [readTimeoutMillis=30000] Idle timeout in milliseconds between two reads.
 *           This is applied to waiting for the response headers and each read of the response
 *           body, not the whole request. Zero uses the default value.
 * @property {Object} [tlsOptions] TLS options of `tls.connect()` such as `ca`, `cert`, `key` and
 *           `rejectUnauthorized`.
 */

/**
 * Options of the HTTP client `Client` that contains OAuth2 information.
 *
 * @typedef {Object} ClientOptions
 * @property {string} authBase `sylvia-iot-auth` base path with scheme. For example
 *           `http://localhost:1080/auth`.
 * @property {string} coremgrBase `sylvia-iot-coremgr` base path with scheme. For example
 *           `http://localhost:1080/coremgr`.
 * @property {string} clientId Client ID.
 * @property {string} clientSecret Client secret.
 * @property {number} [connectTimeoutMillis=10000] Connection timeout in milliseconds. See
 *           `HttpAgentOptions`.
 * @property {number} [readTimeoutMillis=30000] Idle timeout in milliseconds between two reads.
 *           See `HttpAgentOptions`.
 * @property {Object} [tlsOptions] TLS options of `tls.connect()`.
 */

/**
 * Client response.
 *
 * @typedef {Object} ClientResponse
 * @property {number} status Status code.
 * @property {Object|Array|Buffer} body The JSON body, or the raw body if it is not JSON.
 */

/**
 * The OAuth2 error response.
 *
 * @class Oauth2Error
 */
class Oauth2Error extends SdkError {
  /**
   * @param {string} error Error code.
   * @param {string} [errorMessage] Detail message.
   */
  constructor(error, errorMessage) {
    super(`error: ${error}, error_message: ${errorMessage || ''}`);
    this.name = 'Oauth2Error';
    this.error = error;
    this.errorMessage = errorMessage || '';
  }

  /**
   * Error code.
   *
   * @type {string}
   */
  error;
  /**
   * Detail message.
   *
   * @type {string}
   */
  errorMessage;
}

/**
 * The Sylvia-IoT API error response.
 *
 * @class ApiError
 */
class ApiError extends SdkError {
  /**
   * @param {string} code Error code. See `ErrorCode`.
   * @param {string} [message] Detail message.
   * @param {Object} [options] Error options such as `cause`.
   */
  constructor(code, message, options) {
    super(message || '', options);
    this.name = 'ApiError';
    this.code = code;
  }

  /**
   * Error code. See `ErrorCode`.
   *
   * @type {string}
   */
  code;
}

/**
 * To create an HTTP agent (an `undici` dispatcher) with the connection timeout and the idle read
 * timeout. The trace context is not injected automatically.
 *
 * @param {HttpAgentOptions} [opts]
 * @returns {Agent}
 * @throws {Error} Wrong arguments.
 */
function newHttpAgent(opts) {
  if (opts === undefined || opts === null) {
    opts = {};
  } else if (typeof opts !== DataTypes.Object || Array.isArray(opts)) {
    throw Error('`opts` is not an object');
  }
  validateUint(opts.connectTimeoutMillis, 'connectTimeoutMillis');
  validateUint(opts.readTimeoutMillis, 'readTimeoutMillis');
  if (
    opts.tlsOptions !== undefined &&
    opts.tlsOptions !== null &&
    (typeof opts.tlsOptions !== DataTypes.Object || Array.isArray(opts.tlsOptions))
  ) {
    throw Error('`tlsOptions` is not an object');
  }
  const readTimeout = opts.readTimeoutMillis || DEF_READ_TIMEOUT;
  return new Agent({
    connect: {
      ...(opts.tlsOptions || {}),
      timeout: opts.connectTimeoutMillis || DEF_CONNECT_TIMEOUT,
    },
    headersTimeout: readTimeout,
    bodyTimeout: readTimeout,
  });
}

/**
 * The HTTP client to request Sylvia-IoT APIs. With this client, you do not need to handle 401
 * refresh token flow.
 *
 * @class Client
 */
class Client {
  /**
   * Create an instance.
   *
   * @param {ClientOptions} opts
   * @throws {Error} Wrong arguments.
   */
  constructor(opts) {
    if (!opts || typeof opts !== DataTypes.Object || Array.isArray(opts)) {
      throw Error('`opts` is not an object');
    } else if (!opts.authBase || typeof opts.authBase !== DataTypes.String) {
      throw Error('`opts.authBase` is not a string');
    } else if (!opts.coremgrBase || typeof opts.coremgrBase !== DataTypes.String) {
      throw Error('`opts.coremgrBase` is not a string');
    } else if (!opts.clientId || typeof opts.clientId !== DataTypes.String) {
      throw Error('`opts.clientId` is not a string');
    } else if (!opts.clientSecret || typeof opts.clientSecret !== DataTypes.String) {
      throw Error('`opts.clientSecret` is not a string');
    }

    this.#agent = newHttpAgent({
      connectTimeoutMillis: opts.connectTimeoutMillis,
      readTimeoutMillis: opts.readTimeoutMillis,
      tlsOptions: opts.tlsOptions,
    });
    this.#authBase = opts.authBase;
    this.#coremgrBase = opts.coremgrBase;
    this.#clientId = opts.clientId;
    this.#clientSecret = opts.clientSecret;
    this.#accessToken = null;
    this.#tokenPromise = null;
  }

  /**
   * Execute a Sylvia-IoT API request. The trace context of the active context is injected into
   * request headers.
   *
   * @async
   * @param {string} method
   * @param {string} apiPath The relative path (of the coremgr base) the API with query string. For
   *        example: `/api/v1/user/list?contains=word`, the client will do a request with
   *        `http://coremgr-host/coremgr/api/v1/user/list?contains=word` URL.
   * @param {Object|Array} [body] The JSON body.
   * @returns {Promise<ClientResponse>}
   * @throws {Error} Wrong arguments.
   * @throws {Oauth2Error} Errors of the OAuth2 token API.
   * @throws {SdkError} Network errors.
   */
  async request(method, apiPath, body) {
    if (!method || typeof method !== DataTypes.String) {
      throw Error('`method` is not a string');
    } else if (!apiPath || typeof apiPath !== DataTypes.String) {
      throw Error('`apiPath` is not a string');
    } else if (body !== undefined && (!body || typeof body !== DataTypes.Object)) {
      throw Error('`body` is not an object');
    }

    const url = `${this.#coremgrBase}${apiPath}`;
    const reqBody = body === undefined ? undefined : JSON.stringify(body);
    for (let retry = 1; ; retry--) {
      const token = this.#accessToken || (await this.#getToken());
      const headers = { authorization: `Bearer ${token}` };
      if (reqBody !== undefined) {
        headers['content-type'] = 'application/json';
      }
      injectHttp(headers);
      const res = await this.#do(url, { method, headers, body: reqBody });
      if (res.status !== 401 || retry <= 0) {
        return { status: res.status, body: parseBody(res.body) };
      }
      if (this.#accessToken === token) {
        this.#accessToken = null;
      }
    }
  }

  /**
   * To do the request and read the response body.
   *
   * @param {string} url
   * @param {Object} opts
   * @returns {Promise<{status: number, body: Buffer}>}
   * @throws {SdkError}
   */
  async #do(url, opts) {
    try {
      const res = await request(url, { ...opts, dispatcher: this.#agent });
      const body = Buffer.from(await res.body.arrayBuffer());
      return { status: res.statusCode, body };
    } catch (err) {
      throw new SdkError(`${err.message}`, { cause: err });
    }
  }

  /**
   * To get the access token. Concurrent requests share the same token request.
   *
   * @returns {Promise<string>}
   */
  #getToken() {
    if (!this.#tokenPromise) {
      this.#tokenPromise = this.#authToken().finally(() => {
        this.#tokenPromise = null;
      });
    }
    return this.#tokenPromise;
  }

  /**
   * To authorize the client and get the access token.
   *
   * @returns {Promise<string>} The access token.
   * @throws {Oauth2Error}
   * @throws {SdkError}
   */
  async #authToken() {
    const auth = `${formEncode(this.#clientId)}:${formEncode(this.#clientSecret)}`;
    const headers = {
      accept: 'application/json',
      authorization: `Basic ${Buffer.from(auth).toString('base64')}`,
      'content-type': 'application/x-www-form-urlencoded',
    };
    injectHttp(headers);
    const res = await this.#do(`${this.#authBase}/oauth2/token`, {
      method: 'POST',
      headers,
      body: new URLSearchParams({ grant_type: 'client_credentials' }).toString(),
    });
    let body;
    try {
      body = JSON.parse(res.body.toString());
    } catch (err) {
      throw new SdkError(`invalid token response with status ${res.status}`, { cause: err });
    }
    if (res.status !== 200) {
      throw new Oauth2Error(`${body && body.error}`, body && body.error_message);
    } else if (!body || typeof body.access_token !== DataTypes.String) {
      throw new SdkError('invalid token response without access_token');
    }
    this.#accessToken = body.access_token;
    return body.access_token;
  }

  /** @type {Agent} */
  #agent;
  /**
   * `sylvia-iot-auth` base path.
   *
   * @type {string}
   */
  #authBase;
  /**
   * `sylvia-iot-coremgr` base path.
   *
   * @type {string}
   */
  #coremgrBase;
  /**
   * Client ID.
   *
   * @type {string}
   */
  #clientId;
  /**
   * Client secret.
   *
   * @type {string}
   */
  #clientSecret;
  /**
   * The access token.
   *
   * @type {?string}
   */
  #accessToken;
  /**
   * The pending token request.
   *
   * @type {?Promise<string>}
   */
  #tokenPromise;
}

/**
 * To parse the JSON body. Returns the raw body if it is not JSON.
 *
 * @param {Buffer} body
 * @returns {Object|Array|Buffer}
 */
function parseBody(body) {
  if (body.length > 0) {
    try {
      return JSON.parse(body.toString());
    } catch (_e) {}
  }
  return body;
}

/**
 * To encode the client ID and the secret with `application/x-www-form-urlencoded` for the basic
 * authentication (RFC 6749 section 2.3.1).
 *
 * @param {string} value
 * @returns {string}
 */
function formEncode(value) {
  return new URLSearchParams({ v: value }).toString().substring(2);
}

/**
 * @param {*} value
 * @param {string} name
 * @throws {Error} Wrong arguments.
 */
function validateUint(value, name) {
  if (value !== undefined && (!Number.isInteger(value) || value < 0)) {
    throw Error(`\`${name}\` is not a non-negative integer`);
  }
}

module.exports = {
  ApiError,
  Client,
  DEF_CONNECT_TIMEOUT,
  DEF_READ_TIMEOUT,
  Oauth2Error,
  newHttpAgent,
};
