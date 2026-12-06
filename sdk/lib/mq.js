'use strict';

/**
 * Internal utilities of application/network managers.
 *
 * @private
 * @module sylvia-iot-sdk/lib/mq
 */

const { util: pbUtil } = require('protobufjs/minimal');

const gmq = require('general-mq');
const { GmqError, MqttConnection } = gmq;
const { DataTypes, Errors: GmqErrors, Events, Status } = gmq.constants;

const { Connection } = require('../mq/lib');
const { ContentType, Format, MgrStatus } = require('../mq/constants');
const { mqHeaders, withMqSpan } = require('./otel');

/** Default AMQP prefetch and MQTT receive maximum. */
const DEF_PREFETCH = 100;

/**
 * @private
 * @typedef {Object} DataMqQueues
 * @property {AmqpQueue|MqttQueue} uldata
 * @property {AmqpQueue|MqttQueue} dldata
 * @property {?AmqpQueue|?MqttQueue} dldataResp (for application only)
 * @property {AmqpQueue|MqttQueue} dldataResult
 * @property {?AmqpQueue|?MqttQueue} ctrl (for network only)
 */
/**
 * The status of the manager.
 *
 * @private
 */
class MgrState {
  /**
   * @param {Object} mgr The manager.
   * @param {Object} handler The handler of the manager.
   * @param {Array<AmqpQueue|MqttQueue>} queues
   */
  constructor(mgr, handler, queues) {
    this.#mgr = mgr;
    this.#handler = handler;
    this.#queues = queues;
    this.#status = MgrStatus.NotReady;
    this.#waiters = new Set();
    this.#closed = false;
  }

  /**
   * @returns {MgrStatus}
   */
  status() {
    return this.#status;
  }

  /**
   * To update the status from queue statuses and notify the handler if it is changed.
   */
  update() {
    if (this.#closed) {
      return;
    }
    const ready = this.#queues.every((q) => q.status() === Status.Connected);
    const status = ready ? MgrStatus.Ready : MgrStatus.NotReady;
    if (this.#status === status) {
      return;
    }
    this.#status = status;
    if (ready) {
      for (const waiter of this.#waiters) {
        waiter.done(null);
      }
    }
    callHandler(() => this.#handler.onStatusChange(this.#mgr, status));
  }

  /**
   * To notify the handler with the queue error.
   *
   * @param {Error} err
   */
  error(err) {
    if (this.#closed || typeof this.#handler.onError !== DataTypes.Function) {
      return;
    }
    callHandler(() => this.#handler.onError(this.#mgr, err));
  }

  /**
   * To wait for `Ready`.
   *
   * @param {number} [timeoutMillis] Zero or `undefined` means no timeout.
   * @returns {Promise<void>}
   * @throws {GmqError} `ConnectTimeout` for the timeout or `NotConnected` for closing.
   */
  waitReady(timeoutMillis) {
    if (timeoutMillis !== undefined && (!Number.isInteger(timeoutMillis) || timeoutMillis < 0)) {
      return Promise.reject(Error('`timeoutMillis` is not a non-negative integer'));
    } else if (this.#closed) {
      return Promise.reject(new GmqError(GmqErrors.NotConnected));
    } else if (this.#status === MgrStatus.Ready) {
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      const waiter = {
        timer: null,
        done: (err) => {
          clearTimeout(waiter.timer);
          this.#waiters.delete(waiter);
          if (err) {
            reject(err);
          } else {
            resolve();
          }
        },
      };
      if (timeoutMillis) {
        waiter.timer = setTimeout(
          () => waiter.done(new GmqError(GmqErrors.ConnectTimeout)),
          timeoutMillis,
        );
      }
      this.#waiters.add(waiter);
    });
  }

  /**
   * @returns {boolean} `true` if the manager is closed.
   */
  closed() {
    return this.#closed;
  }

  /**
   * To stop notifying the handler and reject waiters.
   */
  close() {
    this.#closed = true;
    for (const waiter of this.#waiters) {
      waiter.done(new GmqError(GmqErrors.NotConnected));
    }
  }

  #mgr;
  #handler;
  /** @type {Array<AmqpQueue|MqttQueue>} */
  #queues;
  /** @type {MgrStatus} */
  #status;
  /** @type {Set<{timer: ?NodeJS.Timeout, done: function}>} */
  #waiters;
  /** @type {boolean} */
  #closed;
}

/**
 * Utility function to get the message queue connection instance. A new connection will be created
 * and connected if the key (see `connKey()`) does not exist.
 *
 * @private
 * @param {Map<string, Connection>} connPool
 * @param {URL} hostUri
 * @param {Options} opts
 * @returns {{conn: Connection, key: string}}
 * @throws {Error} Wrong arguments.
 */
function getConnection(connPool, hostUri, opts) {
  const prefetch = opts.prefetch || DEF_PREFETCH;
  const key = connKey(hostUri, prefetch);
  const uri = hostUri.toString();

  let conn = connPool.get(key);
  if (conn) {
    return { conn, key };
  }

  let c;
  switch (hostUri.protocol) {
    case 'amqp:':
    case 'amqps:':
      c = new gmq.AmqpConnection({ uri, tlsOptions: opts.tlsOptions || undefined });
      break;
    case 'mqtt:':
    case 'mqtts:':
      c = new gmq.MqttConnection({
        uri,
        receiveMaximum: prefetch,
        tlsOptions: opts.tlsOptions || undefined,
      });
      break;
    default:
      throw Error(`unsupport scheme ${hostUri.protocol}`);
  }
  conn = new Connection(c);
  connPool.set(key, conn);
  c.connect();
  return { conn, key };
}

/**
 * Utility function to remove connection from the pool if the reference count meet zero.
 *
 * @private
 * @async
 * @param {Map<string, Connection>} connPool
 * @param {string} key
 * @param {number} count
 * @returns {Promise<void>}
 * @throws {SdkError}
 */
async function removeConnection(connPool, key, count) {
  const conn = connPool.get(key);
  if (!conn) {
    return;
  }

  conn.count -= count;
  if (conn.count <= 0) {
    connPool.delete(key);
    await conn.conn.close();
  }
}

/**
 * To get the key of the connection pool. AMQP uses the URI because each queue has its prefetch.
 * MQTT also uses the prefetch because it is the receive maximum of the whole connection.
 *
 * @private
 * @param {URL} hostUri
 * @param {number} prefetch
 * @returns {string}
 */
function connKey(hostUri, prefetch) {
  if (hostUri.protocol === 'mqtt:' || hostUri.protocol === 'mqtts:') {
    return `${hostUri.toString()} ${prefetch}`;
  }
  return hostUri.toString();
}

/**
 * To validate arguments of managers and get the host URI.
 *
 * @private
 * @param {Map<string, Connection>} connPool
 * @param {URL|string} hostUri
 * @param {Options} opts
 * @param {Object} handler
 * @param {string[]} handlerFns Names of required handler functions.
 * @returns {URL}
 * @throws {Error} Wrong arguments.
 */
function validateMgrArgs(connPool, hostUri, opts, handler, handlerFns) {
  if (!(connPool instanceof Map)) {
    throw Error('`connPool` is not a Connection pool map');
  }
  let uri = null;
  if (hostUri instanceof URL) {
    uri = hostUri;
  } else if (typeof hostUri === DataTypes.String && URL.canParse(hostUri)) {
    uri = new URL(hostUri);
  }
  if (!uri) {
    throw Error('`hostUri` is not a valid URI');
  }
  validateOptions(opts);
  if (!handler || typeof handler !== DataTypes.Object || Array.isArray(handler)) {
    throw Error('`handler` is not an object');
  }
  for (const name of ['onStatusChange', ...handlerFns]) {
    if (typeof handler[name] !== DataTypes.Function) {
      throw Error(`\`handler.${name}\` is not a function`);
    }
  }
  if (handler.onError !== undefined && typeof handler.onError !== DataTypes.Function) {
    throw Error('`handler.onError` is not a function');
  }
  return uri;
}

/**
 * To validate options.
 *
 * @private
 * @param {Options} opts
 * @throws {Error} Wrong arguments.
 */
function validateOptions(opts) {
  if (!opts || typeof opts !== DataTypes.Object || Array.isArray(opts)) {
    throw Error('`opts` is not an object');
  } else if (opts.unitId !== undefined && typeof opts.unitId !== DataTypes.String) {
    throw Error('`opts.unitId` is not a string');
  } else if (opts.unitCode !== undefined && typeof opts.unitCode !== DataTypes.String) {
    throw Error('`opts.unitCode` is not a string');
  } else if (!opts.id || typeof opts.id !== DataTypes.String) {
    throw Error('`opts.id` is not a non-empty string');
  } else if (!opts.name || typeof opts.name !== DataTypes.String) {
    throw Error('`opts.name` is not a non-empty string');
  } else if (
    opts.prefetch !== undefined &&
    (!Number.isInteger(opts.prefetch) || opts.prefetch < 0 || opts.prefetch > 65535)
  ) {
    throw Error('`opts.prefetch` is not an integer between 0 and 65535');
  } else if (opts.persistent !== undefined && typeof opts.persistent !== DataTypes.Boolean) {
    throw Error('`opts.persistent` is not a boolean');
  } else if (opts.sharedPrefix !== undefined && typeof opts.sharedPrefix !== DataTypes.String) {
    throw Error('`opts.sharedPrefix` is not a string');
  } else if (opts.format !== undefined && !Object.values(Format).includes(opts.format)) {
    throw Error('`opts.format` is not `json` or `protobuf`');
  } else if (
    opts.tlsOptions !== undefined &&
    opts.tlsOptions !== null &&
    (typeof opts.tlsOptions !== DataTypes.Object || Array.isArray(opts.tlsOptions))
  ) {
    throw Error('`opts.tlsOptions` is not an object');
  }
  if ((opts.unitId && !opts.unitCode) || (!opts.unitId && opts.unitCode)) {
    throw Error('`opts.unitId` and `opts.unitCode` must both empty or non-empty');
  }
}

/**
 * The utility function for creating application/network queue. The return object contains:
 * - `[prefix].[unit].[code].uldata`
 * - `[prefix].[unit].[code].dldata`
 * - `[prefix].[unit].[code].dldata-resp`
 * - `[prefix].[unit].[code].dldata-result`
 * - `[prefix].[unit].[code].ctrl`
 *
 * @private
 * @param {Connection} conn
 * @param {Options} opts
 * @param {string} prefix
 * @param {bool} isNetwork
 * @returns {DataMqQueues}
 * @throws {Error} Wrong parameters.
 */
function newDataQueues(conn, opts, prefix, isNetwork) {
  if (!(conn instanceof Connection)) {
    throw Error('`conn` is not a Connection');
  } else if (!prefix || typeof prefix !== DataTypes.String) {
    throw Error('`prefix` is not a string');
  } else if (typeof isNetwork !== DataTypes.Boolean) {
    throw Error('`isNetwork` is not a boolean');
  }
  validateOptions(opts);

  const isMqtt = conn.conn instanceof MqttConnection;
  const Queue = isMqtt ? gmq.MqttQueue : gmq.AmqpQueue;
  const qNamePrefix = `${prefix}.${opts.unitCode || '_'}.${opts.name}`;
  const newQueue = (suffix, isRecv) => {
    const qOpts = { name: `${qNamePrefix}.${suffix}`, isRecv, reliable: true, broadcast: false };
    if (isMqtt) {
      qOpts.sharedPrefix = opts.sharedPrefix;
    } else {
      qOpts.prefetch = opts.prefetch || DEF_PREFETCH;
      qOpts.persistent = opts.persistent || false;
    }
    return new Queue(qOpts, conn.conn);
  };

  return {
    uldata: newQueue('uldata', !isNetwork),
    dldata: newQueue('dldata', isNetwork),
    dldataResp: isNetwork ? null : newQueue('dldata-resp', true),
    dldataResult: newQueue('dldata-result', !isNetwork),
    ctrl: isNetwork ? newQueue('ctrl', true) : null,
  };
}

/**
 * To watch status and error events of queues and set message handlers.
 *
 * @private
 * @param {MgrState} state
 * @param {Array<AmqpQueue|MqttQueue>} queues
 * @param {Map<AmqpQueue|MqttQueue, function(AmqpQueue|MqttQueue, Object): Promise>} msgHandlers
 */
function watchQueues(state, queues, msgHandlers) {
  for (const queue of queues) {
    queue.on(Events.Status, () => state.update());
    queue.on(Events.Error, (err) => state.error(err));
    const msgHandler = msgHandlers.get(queue);
    if (msgHandler) {
      queue.setMsgHandler(msgHandler);
    }
  }
}

/**
 * To close queues and remove the connection.
 *
 * @private
 * @param {MgrState} state
 * @param {Array<AmqpQueue|MqttQueue>} queues
 * @param {Map<string, Connection>} connPool
 * @param {string} connKey
 * @returns {Promise<void>}
 * @throws {SdkError}
 */
async function closeQueues(state, queues, connPool, connKey) {
  // Closing again must not release the shared connection again.
  if (state.closed()) {
    return;
  }
  state.close();
  for (const queue of queues) {
    queue.removeAllListeners();
    await queue.close();
  }
  await removeConnection(connPool, connKey, queues.length);
}

/**
 * To decode the received message and call the handler in the consumer span. The message is
 * acknowledged if the handler resolves and negatively acknowledged if the handler rejects.
 * Messages with unknown content types or invalid content are acknowledged and dropped.
 *
 * @private
 * @param {AmqpQueue|MqttQueue} queue
 * @param {AmqpMessage|MqttMessage} msg
 * @param {function(Buffer, Format): Object} decode
 * @param {function(Object): Promise} handle
 * @returns {Promise<void>}
 */
function handleMessage(queue, msg, decode, handle) {
  return withMqSpan(queue.name(), msg.headers, async () => {
    let data;
    try {
      const format = formatFromContentType(msg.contentType);
      if (!format) {
        throw Error(`unknown content type ${msg.contentType}`);
      }
      data = decode(msg.payload, format);
    } catch (_e) {
      await msg.ack().catch(() => {});
      return;
    }
    try {
      await handle(data);
    } catch (_e) {
      await msg.nack().catch(() => {});
      return;
    }
    await msg.ack().catch(() => {});
  });
}

/**
 * To call the handler and ignore errors.
 *
 * @private
 * @param {function} fn
 */
function callHandler(fn) {
  try {
    const result = fn();
    if (result && typeof result.catch === DataTypes.Function) {
      result.catch(() => {});
    }
  } catch (_e) {}
}

/**
 * To get the format of the received message. No content type means JSON.
 *
 * @param {?string} contentType
 * @returns {?Format} `null` for unknown content types.
 */
function formatFromContentType(contentType) {
  switch (contentType || '') {
    case '':
    case ContentType.Json:
      return Format.Json;
    case ContentType.Protobuf:
    case 'application/protobuf':
      return Format.Protobuf;
  }
  return null;
}

/**
 * To check the message size and send the message in the background. The trace context of the
 * active context is propagated with message headers.
 *
 * @private
 * @param {AmqpQueue|MqttQueue} queue
 * @param {Format} format
 * @param {Buffer} payload
 * @throws {GmqError} `PacketTooLarge`.
 */
function sendMsg(queue, format, payload) {
  const props = { headers: mqHeaders() };
  if (format === Format.Protobuf) {
    props.contentType = ContentType.Protobuf;
  }
  queue.checkMsgSize(payload.length, props);
  queue.sendMsg(payload, props).catch(() => {});
}

/**
 * To convert a protobuf 64-bit integer (`number` or `Long`) to `number`.
 *
 * @private
 * @param {number|Object} value
 * @returns {number}
 */
function toNumber(value) {
  if (typeof value === DataTypes.Number) {
    return value;
  }
  return pbUtil.LongBits.from(value).toNumber();
}

/**
 * To convert a JSON object to bytes.
 *
 * @private
 * @param {Object} [value]
 * @returns {Buffer|undefined}
 */
function jsonToBytes(value) {
  return value ? Buffer.from(JSON.stringify(value)) : undefined;
}

/**
 * To convert bytes to a JSON object.
 *
 * @private
 * @param {Buffer} bytes
 * @returns {Object}
 * @throws {Error} Not a JSON object.
 */
function bytesToJson(bytes) {
  return validJsonObject(JSON.parse(Buffer.from(bytes).toString()));
}

/**
 * @private
 * @param {*} value
 * @returns {Object|undefined} `undefined` for `undefined` and `null`.
 * @throws {Error} Not a JSON object.
 */
function validJsonObject(value) {
  if (value === undefined || value === null) {
    return undefined;
  } else if (typeof value !== DataTypes.Object || Array.isArray(value)) {
    throw Error('not a JSON object');
  }
  return value;
}

/**
 * To parse the time string.
 *
 * @private
 * @param {string} value
 * @returns {Date}
 * @throws {Error} Invalid time.
 */
function parseTime(value) {
  const time = typeof value === DataTypes.String ? new Date(value) : null;
  if (!time || Number.isNaN(time.getTime())) {
    throw Error(`invalid time ${value}`);
  }
  return time;
}

/**
 * To parse the hexadecimal string.
 *
 * @private
 * @param {string} value
 * @returns {Buffer}
 * @throws {Error} Invalid hexadecimal string.
 */
function parseHex(value) {
  if (typeof value !== DataTypes.String || !/^([0-9a-fA-F]{2})*$/.test(value)) {
    throw Error('invalid hexadecimal string');
  }
  return Buffer.from(value, 'hex');
}

/**
 * @private
 * @param {*} value
 * @param {string} name
 * @returns {string}
 * @throws {Error} Not a string.
 */
function requireString(value, name) {
  if (typeof value !== DataTypes.String) {
    throw Error(`\`${name}\` is not a string`);
  }
  return value;
}

/**
 * @private
 * @param {*} value
 * @param {string} name
 * @returns {string|undefined}
 * @throws {Error} Not a string.
 */
function optionalString(value, name) {
  if (value === undefined || value === null) {
    return undefined;
  }
  return requireString(value, name);
}

/**
 * To validate the optional JSON object of sending data.
 *
 * @private
 * @param {*} value
 * @param {string} name
 * @throws {Error} Not an object.
 */
function validateExtension(value, name) {
  if (
    value !== undefined &&
    value !== null &&
    (typeof value !== DataTypes.Object || Array.isArray(value))
  ) {
    throw Error(`\`${name}\` is not an object`);
  }
}

module.exports = {
  MgrState,
  bytesToJson,
  closeQueues,
  getConnection,
  handleMessage,
  jsonToBytes,
  newDataQueues,
  optionalString,
  parseHex,
  parseTime,
  requireString,
  sendMsg,
  toNumber,
  validJsonObject,
  validateExtension,
  validateMgrArgs,
  watchQueues,
};
