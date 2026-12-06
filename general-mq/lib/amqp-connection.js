'use strict';

const { EventEmitter } = require('events');
const { URL } = require('url');

const amqplib = require('amqplib');

const { DataTypes, Errors, Events, Status } = require('./constants');
const {
  GmqError,
  emitError,
  validateTimeout,
  validateTlsOptions,
  validateUint,
  waitConnected,
} = require('./lib');

const DEF_URI = 'amqp://localhost';
const DEF_CONN_TIMEOUT = 3000;
const DEF_RECONN = 1000;

/**
 * Connection error event. This is emitted only when there are listeners.
 *
 * @event AmqpConnection#error
 * @type {Error}
 */

/**
 * Connection status event.
 *
 * @event AmqpConnection#status
 * @type {Status}
 */

/**
 * Manages an AMQP connection.
 *
 * @class AmqpConnection
 * @fires AmqpConnection#error
 * @fires AmqpConnection#status
 */
class AmqpConnection extends EventEmitter {
  /**
   * @constructor
   * @param {Object} [opts] The connection options.
   *   @param {string} [opts.uri='amqp://localhost'] Connection URI. Use
   *          `amqp|amqps://username:password@host:port/vhost` format.
   *   @param {number} [opts.connectTimeoutMillis=3000] Connection timeout in milliseconds. Zero
   *          uses the default value.
   *   @param {number} [opts.reconnectMillis=1000] Time in milliseconds from disconnection to
   *          reconnection. Zero uses the default value.
   *   @param {tls.ConnectionOptions} [opts.tlsOptions] TLS options for `amqps` such as `ca`,
   *          `cert`, `key` and `rejectUnauthorized`. These are passed to `tls.connect()`.
   * @throws {Error} Wrong arguments.
   */
  constructor(opts) {
    super();

    if (opts === undefined) {
      opts = {};
    } else if (!opts || typeof opts !== DataTypes.Object || Array.isArray(opts)) {
      throw Error('`opts` is not an object');
    }
    if (opts.uri !== undefined) {
      if (!opts.uri || typeof opts.uri !== DataTypes.String) {
        throw Error('`uri` is not a string');
      } else if (!URL.canParse(opts.uri)) {
        throw Error('`uri` is not a valid URI');
      }
      const u = new URL(opts.uri);
      if (u.protocol !== 'amqp:' && u.protocol !== 'amqps:') {
        throw Error('`uri` scheme only support `amqp` and `amqps`');
      } else if (!u.hostname) {
        throw Error('`uri` has no host');
      }
    }
    validateUint(opts.connectTimeoutMillis, 'connectTimeoutMillis');
    validateUint(opts.reconnectMillis, 'reconnectMillis');
    validateTlsOptions(opts.tlsOptions);

    this.#opts = {
      uri: opts.uri || DEF_URI,
      connectTimeoutMillis: opts.connectTimeoutMillis || DEF_CONN_TIMEOUT,
      reconnectMillis: opts.reconnectMillis || DEF_RECONN,
      tlsOptions: opts.tlsOptions ? { ...opts.tlsOptions } : null,
    };
    this.#status = Status.Closed;
    this.#running = false;
    this.#conn = null;
    this.#timer = null;
  }

  /**
   * To get the connection status.
   *
   * @returns {Status}
   */
  status() {
    return this.#status;
  }

  /**
   * To connect to the message broker. The `AmqpConnection` will report status with Status and
   * reconnect automatically.
   */
  connect() {
    if (this.#running) {
      return;
    }
    this.#running = true;
    this.#setStatus(Status.Connecting);
    this.#innerConnect();
  }

  /**
   * To connect to the message broker and wait for the connected status, the first error or the
   * timeout. The connection keeps reconnecting after errors and the timeout.
   *
   * @async
   * @param {number} timeoutMillis
   * @returns {Promise<void>}
   * @throws {Error} The first error, or `GmqError` with `ConnectTimeout` or `NotConnected`.
   */
  async connectAsync(timeoutMillis) {
    validateTimeout(timeoutMillis);
    const wait = waitConnected(this, timeoutMillis);
    this.connect();
    await wait;
  }

  /**
   * To close the connection.
   *
   * @async
   * @returns {Promise<void>}
   */
  async close() {
    if (!this.#running) {
      return;
    }
    this.#running = false;
    clearTimeout(this.#timer);
    this.#timer = null;
    this.#setStatus(Status.Closing);

    const conn = this.#conn;
    this.#conn = null;
    if (conn) {
      // The connection may have been closed by the broker.
      await conn.close().catch(() => {});
      conn.removeAllListeners();
      conn.on(Events.Error, () => {});
    }
    this.#setStatus(Status.Closed);
  }

  /**
   * To get the raw AMQP connection instance for channel declaration.
   *
   * @private
   * @returns {?amqplib.ChannelModel} The connection instance.
   */
  getRawConnection() {
    return this.#conn;
  }

  async #innerConnect() {
    const socketOpts = {
      ...(this.#opts.tlsOptions || {}),
      timeout: this.#opts.connectTimeoutMillis,
    };

    let timer;
    const connecting = amqplib.connect(this.#opts.uri, socketOpts);
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(
        () => reject(new GmqError(Errors.ConnectTimeout)),
        this.#opts.connectTimeoutMillis,
      );
    });
    let conn;
    try {
      conn = await Promise.race([connecting, timeout]);
    } catch (err) {
      // Close the connection that is established after the timeout.
      connecting.then((c) => c.close().catch(() => {})).catch(() => {});
      if (this.#running && this.#status === Status.Connecting) {
        emitError(this, err);
        this.#timer = setTimeout(() => this.#innerConnect(), this.#opts.reconnectMillis);
      }
      return;
    } finally {
      clearTimeout(timer);
    }

    if (!this.#running || this.#status !== Status.Connecting) {
      conn.on(Events.Error, () => {});
      conn.close().catch(() => {});
      return;
    }
    conn.on('close', () => this.#onClose(conn));
    conn.on(Events.Error, (err) => {
      if (this.#running) {
        emitError(this, err);
      }
    });
    this.#conn = conn;
    this.#setStatus(Status.Connected);
  }

  /**
   * To handle the closing of the connection by the broker or the network.
   *
   * @param {amqplib.ChannelModel} conn
   */
  #onClose(conn) {
    if (this.#conn !== conn) {
      return;
    }
    this.#conn = null;
    if (!this.#running) {
      return;
    }
    this.#setStatus(Status.Disconnected);
    this.#timer = setTimeout(() => {
      if (!this.#running) {
        return;
      }
      this.#setStatus(Status.Connecting);
      this.#innerConnect();
    }, this.#opts.reconnectMillis);
  }

  /**
   * To set the status and emit the status event if the status is changed.
   *
   * @param {Status} status
   */
  #setStatus(status) {
    if (this.#status === status) {
      return;
    }
    this.#status = status;
    this.emit(Events.Status, status);
  }

  #opts;
  /** @type {Status} */
  #status;
  /**
   * The connection is started by `connect()` and not closed.
   *
   * @type {boolean}
   */
  #running;
  /** @type {?amqplib.ChannelModel} */
  #conn;
  /** @type {?NodeJS.Timeout} */
  #timer;
}

module.exports = {
  AmqpConnection,
};
