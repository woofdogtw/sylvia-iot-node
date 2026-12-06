'use strict';

const { randomInt } = require('crypto');
const { EventEmitter } = require('events');

const { DataTypes, Errors, Events, Status } = require('./constants');

const ALPHANUMERIC = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';

/**
 * Error messages of error codes.
 */
const ERROR_MESSAGES = {
  [Errors.ConfirmTimeout]: 'confirm timeout',
  [Errors.ConnectTimeout]: 'connect timeout',
  [Errors.ConnectionLost]: 'connection lost before receiving the confirm',
  [Errors.Nacked]: 'the message is rejected by the broker',
  [Errors.NoMsgHandler]: 'no message handler',
  [Errors.NotConnected]: 'not connected',
  [Errors.QueueIsReceiver]: 'this queue is a receiver',
  [Errors.Unroutable]: 'no receiver can receive the message',
  [Errors.PacketTooLarge]: 'the message exceeds the maximum packet size',
};

/**
 * The general purposed error type for SDK errors.
 */
class SdkError extends Error {
  /**
   * @param {string} message
   * @param {Object} [options] Options of `Error` such as `cause`.
   */
  constructor(message, options) {
    super(message, options);
    this.name = 'SdkError';
  }
}

/**
 * The error of general-mq. Use `code` (one of {@link Errors}) to check the error.
 */
class GmqError extends SdkError {
  /**
   * @param {Errors} code The error code.
   * @param {string} [message] The detail message. Default is the message of the code.
   */
  constructor(code, message) {
    super(message || ERROR_MESSAGES[code] || code);
    this.name = 'GmqError';
    /** @type {Errors} */
    this.code = code;
  }
}

/**
 * Message properties for sending messages.
 *
 * @typedef {Object} MsgProps
 * @property {string} [contentType] The content type of the message. This is the AMQP
 *           `content-type` property or the MQTT 5 `Content Type` property.
 * @property {Array<Array<string>>} [headers] The headers (name/value pairs) of the message.
 *           These are AMQP message headers or MQTT 5 user properties.
 */

/**
 * To validate and normalize message properties.
 *
 * @param {MsgProps} [props]
 * @returns {{contentType: ?string, headers: Array<Array<string>>}}
 * @throws {Error} Wrong arguments.
 */
function normalizeProps(props) {
  if (props === undefined || props === null) {
    return { contentType: null, headers: [] };
  } else if (typeof props !== DataTypes.Object || Array.isArray(props)) {
    throw Error('`props` is not an object');
  } else if (
    props.contentType !== undefined &&
    props.contentType !== null &&
    typeof props.contentType !== DataTypes.String
  ) {
    throw Error('`props.contentType` is not a string');
  } else if (props.headers !== undefined && props.headers !== null) {
    if (!Array.isArray(props.headers)) {
      throw Error('`props.headers` is not an array');
    }
    for (const header of props.headers) {
      if (
        !Array.isArray(header) ||
        header.length !== 2 ||
        typeof header[0] !== DataTypes.String ||
        typeof header[1] !== DataTypes.String
      ) {
        throw Error('`props.headers` must be an array of [string, string]');
      }
    }
  }
  return {
    contentType: props.contentType || null,
    headers: props.headers ? props.headers.map(([name, value]) => [name, value]) : [],
  };
}

/**
 * To validate TLS options.
 *
 * @param {*} tlsOptions
 * @throws {Error} Wrong arguments.
 */
function validateTlsOptions(tlsOptions) {
  if (
    tlsOptions !== undefined &&
    tlsOptions !== null &&
    (typeof tlsOptions !== DataTypes.Object || Array.isArray(tlsOptions))
  ) {
    throw Error('`tlsOptions` is not an object');
  }
}

/**
 * To validate the optional non-negative integer option.
 *
 * @param {*} value
 * @param {string} name
 * @param {number} [max]
 * @throws {Error} Wrong arguments.
 */
function validateUint(value, name, max) {
  if (
    value !== undefined &&
    (!Number.isInteger(value) || value < 0 || (max !== undefined && value > max))
  ) {
    if (max !== undefined) {
      throw Error(`\`${name}\` is not an integer between 0 and ${max}`);
    }
    throw Error(`\`${name}\` is not a non-negative integer`);
  }
}

/**
 * Generate random alphanumeric with the specified length.
 *
 * @param {number} len
 * @returns {string}
 */
function randomString(len) {
  let str = '';
  for (let i = 0; i < len; i++) {
    str += ALPHANUMERIC[randomInt(ALPHANUMERIC.length)];
  }
  return str;
}

/**
 * To emit the error only when there are listeners. `EventEmitter` throws errors without
 * listeners.
 *
 * @param {EventEmitter} emitter
 * @param {Error} err
 */
function emitError(emitter, err) {
  if (emitter.listenerCount(Events.Error) > 0) {
    emitter.emit(Events.Error, err);
  }
}

/**
 * To wait for the connected status, the first error or the timeout.
 *
 * @param {EventEmitter} emitter The connection or the queue.
 * @param {number} timeoutMillis
 * @returns {Promise<void>}
 * @throws {Error} The first error, or {@link GmqError} with `ConnectTimeout` or `NotConnected`.
 */
function waitConnected(emitter, timeoutMillis) {
  return new Promise((resolve, reject) => {
    if (emitter.status() === Status.Connected) {
      return void resolve();
    }

    const finish = (err) => {
      clearTimeout(timer);
      emitter.removeListener(Events.Status, onStatus);
      emitter.removeListener(Events.Error, onError);
      if (err) {
        reject(err);
      } else {
        resolve();
      }
    };
    const onStatus = (status) => {
      if (status === Status.Connected) {
        finish();
      } else if (status === Status.Closing || status === Status.Closed) {
        finish(new GmqError(Errors.NotConnected));
      }
    };
    const onError = (err) => finish(err);
    const timer = setTimeout(() => finish(new GmqError(Errors.ConnectTimeout)), timeoutMillis);
    emitter.on(Events.Status, onStatus);
    emitter.on(Events.Error, onError);
  });
}

/**
 * To validate the timeout of `connectAsync()`.
 *
 * @param {*} timeoutMillis
 * @throws {Error} Wrong arguments.
 */
function validateTimeout(timeoutMillis) {
  if (!Number.isInteger(timeoutMillis) || timeoutMillis <= 0) {
    throw Error('`timeoutMillis` is not a positive integer');
  }
}

module.exports = {
  GmqError,
  SdkError,
  emitError,
  normalizeProps,
  randomString,
  validateTimeout,
  validateTlsOptions,
  validateUint,
  waitConnected,
};
