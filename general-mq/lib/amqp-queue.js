'use strict';

const { EventEmitter } = require('events');

const amqplib = require('amqplib');

const { AmqpConnection } = require('./amqp-connection');
const { DataTypes, Errors, Events, QueuePattern, Status } = require('./constants');
const {
  GmqError,
  SdkError,
  emitError,
  normalizeProps,
  validateTimeout,
  validateUint,
  waitConnected,
} = require('./lib');

const DEF_RECONN = 1000;
const DEF_CONFIRM_TIMEOUT = 10000;
/** The header name of the sequence to map returned messages to confirms. */
const SEQ_HEADER = 'gmq-seq';
/** The error message of amqplib for nacked messages. */
const AMQPLIB_NACKED = 'message nacked';

/**
 * Queue error event. This is emitted only when there are listeners.
 *
 * @event AmqpQueue#error
 * @type {Error}
 */

/**
 * Queue status event.
 *
 * @event AmqpQueue#status
 * @type {Status}
 */

/**
 * The received message.
 *
 * @class AmqpMessage
 */
class AmqpMessage {
  /**
   * @private
   * @param {amqplib.Channel} channel The channel that receives the message.
   * @param {amqplib.ConsumeMessage} raw The raw message.
   */
  constructor(channel, raw) {
    this.#channel = channel;
    this.#raw = raw;
    this.#acked = false;
    this.payload = raw.content;
    this.contentType = raw.properties.contentType || null;
    this.headers = getHeaders(raw.properties.headers);
  }

  /**
   * Use this if the message is processed successfully.
   *
   * @async
   * @returns {Promise<void>}
   * @throws {SdkError} The channel is closed.
   */
  async ack() {
    if (this.#acked) {
      return;
    }
    this.#acked = true;
    try {
      this.#channel.ack(this.#raw);
    } catch (err) {
      throw new SdkError(err.message, { cause: err });
    }
  }

  /**
   * To requeue the message and the broker will send the message in the future.
   *
   * @async
   * @returns {Promise<void>}
   * @throws {SdkError} The channel is closed.
   */
  async nack() {
    if (this.#acked) {
      return;
    }
    this.#acked = true;
    try {
      this.#channel.nack(this.#raw, false, true);
    } catch (err) {
      throw new SdkError(err.message, { cause: err });
    }
  }

  /**
   * The message payload.
   *
   * @type {Buffer}
   */
  payload;
  /**
   * The content type of the message.
   *
   * @type {?string}
   */
  contentType;
  /**
   * The headers (name/value pairs) of the message except internal headers.
   *
   * @type {Array<Array<string>>}
   */
  headers;
  /** @type {amqplib.Channel} */
  #channel;
  /** @type {amqplib.ConsumeMessage} */
  #raw;
  /** @type {boolean} */
  #acked;
}

/**
 * Message handler. Receivers **MUST** call `msg.ack()` or `msg.nack()` for every message.
 *
 * @callback AmqpQueueMsgHandler
 * @param {AmqpQueue} queue The relative queue that receives the incoming message.
 * @param {AmqpMessage} msg The incoming message.
 */

/**
 * @private
 * @typedef {Object} PendingConfirm
 * @property {function} resolve
 * @property {function} reject
 * @property {boolean} returned
 * @property {NodeJS.Timeout} timer
 */

/**
 * Manages an AMQP queue.
 *
 * @class AmqpQueue
 * @fires AmqpQueue#error
 * @fires AmqpQueue#status
 */
class AmqpQueue extends EventEmitter {
  /**
   * @constructor
   * @param {Object} opts The queue options.
   *   @param {string} opts.name The queue name that is used to map a AMQP queue (unicast) or an
   *          exchange (broadcast). The pattern is `^[a-z0-9_-]+([\.]{1}[a-z0-9_-]+)*$`.
   *   @param {boolean} opts.isRecv `true` for the receiver and `false` for the sender.
   *   @param {boolean} opts.reliable Reliable by selecting the confirm channel (for publish).
   *   @param {boolean} opts.broadcast `true` for broadcast and `false` for unicast.
   *   @param {number} [opts.reconnectMillis=1000] Time in milliseconds from disconnection to
   *          reconnection. Zero uses the default value.
   *   @param {number} [opts.prefetch] REQUIRED when `isRecv=true`. The QoS of the receiver queue.
   *          This value MUST be a positive value between 1 to 65535.
   *   @param {boolean} [opts.persistent=false] Use persistent delivery mode.
   *   @param {number} [opts.confirmTimeoutMillis=10000] Time in milliseconds to wait for the
   *          publisher confirm of reliable senders. Zero uses the default value.
   * @param {AmqpConnection} conn The AMQP connection.
   * @throws {Error} Wrong arguments.
   */
  constructor(opts, conn) {
    super();

    if (!opts || typeof opts !== DataTypes.Object || Array.isArray(opts)) {
      throw Error('`opts` is not an object');
    } else if (!(conn instanceof AmqpConnection)) {
      throw Error('`conn` is not a `AmqpConnection` object');
    } else if (typeof opts.name !== DataTypes.String || !QueuePattern.test(opts.name)) {
      throw Error('`name` is not match pattern `^[a-z0-9_-]+([\\.]{1}[a-z0-9_-]+)*$`');
    } else if (typeof opts.isRecv !== DataTypes.Boolean) {
      throw Error('`isRecv` is not boolean');
    } else if (typeof opts.reliable !== DataTypes.Boolean) {
      throw Error('`reliable` is not boolean');
    } else if (typeof opts.broadcast !== DataTypes.Boolean) {
      throw Error('`broadcast` is not boolean');
    } else if (
      opts.isRecv &&
      (!Number.isInteger(opts.prefetch) || opts.prefetch <= 0 || opts.prefetch > 65535)
    ) {
      throw Error('`prefetch` must be a positive integer between 1 to 65535');
    } else if (opts.persistent !== undefined && typeof opts.persistent !== DataTypes.Boolean) {
      throw Error('`persistent` is not boolean');
    }
    validateUint(opts.reconnectMillis, 'reconnectMillis');
    validateUint(opts.confirmTimeoutMillis, 'confirmTimeoutMillis');

    this.#opts = {
      name: opts.name,
      isRecv: opts.isRecv,
      reliable: opts.reliable,
      broadcast: opts.broadcast,
      reconnectMillis: opts.reconnectMillis || DEF_RECONN,
      prefetch: opts.prefetch,
      persistent: opts.persistent || false,
      confirmTimeoutMillis: opts.confirmTimeoutMillis || DEF_CONFIRM_TIMEOUT,
    };
    this.#status = Status.Closed;
    this.#conn = conn;
    this.#running = false;
    this.#opening = false;
    this.#timer = null;
    this.#channel = null;
    this.#confirms = new Map();
    this.#seq = 0;
    this.#msgHandler = null;
    this.#onConnStatusBound = this.#onConnStatus.bind(this);
  }

  /**
   * To get the queue name.
   *
   * @returns {string}
   */
  name() {
    return this.#opts.name;
  }

  /**
   * Is the queue a receiver.
   *
   * @returns {boolean}
   */
  isRecv() {
    return this.#opts.isRecv;
  }

  /**
   * To get the queue status.
   *
   * @returns {Status}
   */
  status() {
    return this.#status;
  }

  /**
   * Set the message handler.
   *
   * @param {AmqpQueueMsgHandler} handler
   * @throws {Error} Wrong arguments.
   */
  setMsgHandler(handler) {
    if (typeof handler !== DataTypes.Function) {
      throw Error('the handler is not a function');
    }
    this.#msgHandler = handler;
  }

  /**
   * To connect to the message queue. The `AmqpQueue` will report status with Status and
   * reconnect automatically.
   *
   * @throws {GmqError} `NoMsgHandler` for receivers without the message handler.
   */
  connect() {
    if (this.#opts.isRecv && !this.#msgHandler) {
      throw new GmqError(Errors.NoMsgHandler);
    }
    if (this.#running) {
      return;
    }
    this.#running = true;
    this.#conn.on(Events.Status, this.#onConnStatusBound);
    this.#setStatus(Status.Connecting);
    this.#open();
  }

  /**
   * To connect to the message queue and wait for the connected status, the first error or the
   * timeout. The queue keeps reconnecting after errors and the timeout.
   *
   * @async
   * @param {number} timeoutMillis
   * @returns {Promise<void>}
   * @throws {Error} The first error, or `GmqError` with `NoMsgHandler`, `ConnectTimeout` or
   *         `NotConnected`.
   */
  async connectAsync(timeoutMillis) {
    validateTimeout(timeoutMillis);
    if (this.#opts.isRecv && !this.#msgHandler) {
      throw new GmqError(Errors.NoMsgHandler);
    }
    const wait = waitConnected(this, timeoutMillis);
    this.connect();
    await wait;
  }

  /**
   * To close the queue.
   *
   * @async
   * @returns {Promise<void>}
   * @throws {SdkError}
   */
  async close() {
    if (!this.#running) {
      return;
    }
    this.#running = false;
    this.#conn.removeListener(Events.Status, this.#onConnStatusBound);
    clearTimeout(this.#timer);
    this.#timer = null;
    this.#setStatus(Status.Closing);

    const channel = this.#channel;
    this.#channel = null;
    this.#rejectConfirms();
    let err;
    if (channel) {
      channel.removeAllListeners();
      channel.on(Events.Error, () => {});
      try {
        await channel.close();
      } catch (e) {
        // The channel has been closed by the broker or the connection.
        if (!(e instanceof amqplib.IllegalOperationError)) {
          err = e;
        }
      }
    }
    this.#setStatus(Status.Closed);
    if (err) {
      throw new SdkError(err.message, { cause: err });
    }
  }

  /**
   * To check if the message can be sent. AMQP has no message size limit in the client side, so
   * this always passes.
   *
   * @param {number} _payloadLen The payload size in bytes.
   * @param {MsgProps} [_props] The message properties.
   */
  checkMsgSize(_payloadLen, _props) {}

  /**
   * To send a message (for senders only). The reliable queue waits for the publisher confirm.
   *
   * @async
   * @param {Buffer} payload The raw data to be sent.
   * @param {MsgProps} [props] The message properties.
   * @returns {Promise<void>}
   * @throws {Error} Wrong arguments.
   * @throws {GmqError} `QueueIsReceiver`, `NotConnected`, `Nacked`, `Unroutable`,
   *         `ConfirmTimeout` or `ConnectionLost`.
   */
  async sendMsg(payload, props) {
    if (!(payload instanceof Buffer)) {
      throw Error('`payload` is not a Buffer');
    }
    const msgProps = normalizeProps(props);
    if (this.#opts.isRecv) {
      throw new GmqError(Errors.QueueIsReceiver);
    }
    const channel = this.#channel;
    if (this.#status !== Status.Connected || !channel) {
      throw new GmqError(Errors.NotConnected);
    }

    const exchange = this.#opts.broadcast ? this.#opts.name : '';
    const routingKey = this.#opts.broadcast ? '' : this.#opts.name;
    // Broadcast messages without subscribers are not errors, so only unicast is mandatory.
    const mandatory = this.#opts.reliable && !this.#opts.broadcast;
    const headers = {};
    for (const [name, value] of msgProps.headers) {
      headers[name] = value;
    }
    const options = { persistent: this.#opts.persistent, mandatory, headers };
    if (msgProps.contentType) {
      options.contentType = msgProps.contentType;
    }

    if (!this.#opts.reliable) {
      let ok;
      try {
        ok = channel.publish(exchange, routingKey, payload, options);
      } catch (_e) {
        throw new GmqError(Errors.NotConnected);
      }
      if (ok) {
        await new Promise((resolve) => setImmediate(resolve));
      } else {
        await new Promise((resolve) => {
          const done = () => {
            channel.removeListener('drain', done);
            channel.removeListener('close', done);
            resolve();
          };
          channel.on('drain', done);
          channel.on('close', done);
        });
      }
      return;
    }

    const seq = ++this.#seq;
    if (mandatory) {
      headers[SEQ_HEADER] = `${seq}`;
    }
    await new Promise((resolve, reject) => {
      const pending = {
        resolve,
        reject,
        returned: false,
        timer: setTimeout(
          () => this.#settleConfirm(seq, new GmqError(Errors.ConfirmTimeout)),
          this.#opts.confirmTimeoutMillis,
        ),
      };
      this.#confirms.set(seq, pending);
      try {
        channel.publish(exchange, routingKey, payload, options, (err) => {
          if (!err) {
            const confirm = this.#confirms.get(seq);
            const result = confirm && confirm.returned ? new GmqError(Errors.Unroutable) : null;
            return void this.#settleConfirm(seq, result);
          } else if (err.message === AMQPLIB_NACKED) {
            return void this.#settleConfirm(seq, new GmqError(Errors.Nacked));
          }
          this.#settleConfirm(seq, new GmqError(Errors.ConnectionLost));
        });
      } catch (_e) {
        this.#settleConfirm(seq, new GmqError(Errors.NotConnected));
      }
    });
  }

  /**
   * Use this if the message is processed successfully. This is the same as `msg.ack()`.
   *
   * @async
   * @param {AmqpMessage} msg
   * @returns {Promise<void>}
   * @throws {Error} Wrong arguments.
   * @throws {SdkError}
   */
  async ack(msg) {
    if (!(msg instanceof AmqpMessage)) {
      throw Error('`msg` is not an AmqpMessage');
    }
    await msg.ack();
  }

  /**
   * To requeue the message and the broker will send the message in the future. This is the same
   * as `msg.nack()`.
   *
   * @async
   * @param {AmqpMessage} msg
   * @returns {Promise<void>}
   * @throws {Error} Wrong arguments.
   * @throws {SdkError}
   */
  async nack(msg) {
    if (!(msg instanceof AmqpMessage)) {
      throw Error('`msg` is not an AmqpMessage');
    }
    await msg.nack();
  }

  /**
   * To open the channel and declare resources.
   */
  async #open() {
    if (!this.#running || this.#status !== Status.Connecting || this.#opening) {
      return;
    }
    if (this.#conn.status() !== Status.Connected) {
      // Wait for the connected status of the connection.
      return;
    }
    const rawConn = this.#conn.getRawConnection();
    if (!rawConn) {
      return void this.#retry();
    }

    this.#opening = true;
    let channel = null;
    try {
      // Only reliable senders need confirms.
      channel =
        this.#opts.reliable && !this.#opts.isRecv
          ? await rawConn.createConfirmChannel()
          : await rawConn.createChannel();
      // Errors of the channel close the channel, and the close event handles them.
      channel.on(Events.Error, (err) => {
        if (this.#running) {
          emitError(this, err);
        }
      });

      let qname = this.#opts.name;
      if (this.#opts.broadcast) {
        await channel.assertExchange(this.#opts.name, 'fanout', { durable: false });
        if (this.#opts.isRecv) {
          const q = await channel.assertQueue('', { exclusive: true });
          qname = q.queue;
          await channel.bindQueue(qname, this.#opts.name, '');
        }
      } else {
        await channel.assertQueue(this.#opts.name, { durable: true });
      }
      if (this.#opts.isRecv) {
        await channel.prefetch(this.#opts.prefetch);
        const ch = channel;
        await channel.consume(qname, (raw) => this.#onMessage(ch, raw), { noAck: false });
      }
    } catch (err) {
      this.#opening = false;
      if (channel) {
        discardChannel(channel);
      }
      if (this.#running && this.#status === Status.Connecting) {
        emitError(this, err);
        this.#retry();
      }
      return;
    }
    this.#opening = false;

    if (!this.#running || this.#status !== Status.Connecting) {
      discardChannel(channel);
      return;
    }
    channel.on('close', () => this.#onChannelClose(channel));
    channel.on('return', (msg) => this.#onReturn(msg));
    this.#channel = channel;
    this.#setStatus(Status.Connected);
  }

  /**
   * To open the channel after `reconnectMillis`.
   */
  #retry() {
    clearTimeout(this.#timer);
    this.#timer = setTimeout(() => {
      this.#timer = null;
      this.#open();
    }, this.#opts.reconnectMillis);
  }

  /**
   * To handle `AmqpConnection` status change events.
   *
   * @param {Status} status The latest status of the relative `AmqpConnection`.
   */
  #onConnStatus(status) {
    if (status === Status.Connected) {
      this.#open();
    } else {
      this.#toDisconnected();
    }
  }

  /**
   * To handle the closing of the channel by the broker or the connection.
   *
   * @param {amqplib.Channel} channel
   */
  #onChannelClose(channel) {
    if (this.#channel !== channel) {
      return;
    }
    this.#toDisconnected();
  }

  /**
   * To change the status to disconnected and reconnect after `reconnectMillis`.
   */
  #toDisconnected() {
    if (!this.#running || this.#status !== Status.Connected) {
      return;
    }
    const channel = this.#channel;
    this.#channel = null;
    if (channel) {
      discardChannel(channel);
    }
    this.#rejectConfirms();
    this.#setStatus(Status.Disconnected);
    clearTimeout(this.#timer);
    this.#timer = setTimeout(() => {
      this.#timer = null;
      if (!this.#running) {
        return;
      }
      this.#setStatus(Status.Connecting);
      this.#open();
    }, this.#opts.reconnectMillis);
  }

  /**
   * To handle the returned (unroutable) message of mandatory publishing.
   *
   * @param {amqplib.Message} msg
   */
  #onReturn(msg) {
    const headers = msg.properties.headers || {};
    const seq = Number.parseInt(`${headers[SEQ_HEADER]}`, 10);
    const confirm = this.#confirms.get(seq);
    if (confirm) {
      confirm.returned = true;
    }
  }

  /**
   * To resolve or reject the pending confirm.
   *
   * @param {number} seq
   * @param {?Error} err
   */
  #settleConfirm(seq, err) {
    const confirm = this.#confirms.get(seq);
    if (!confirm) {
      return;
    }
    this.#confirms.delete(seq);
    clearTimeout(confirm.timer);
    if (err) {
      confirm.reject(err);
    } else {
      confirm.resolve();
    }
  }

  /**
   * To reject all pending confirms with `ConnectionLost`.
   */
  #rejectConfirms() {
    for (const seq of [...this.#confirms.keys()]) {
      this.#settleConfirm(seq, new GmqError(Errors.ConnectionLost));
    }
  }

  /**
   * The message handler of the consumer.
   *
   * @param {amqplib.Channel} channel
   * @param {?amqplib.ConsumeMessage} raw The raw message or `null` for the cancelled consumer.
   */
  #onMessage(channel, raw) {
    if (!raw) {
      // The consumer is cancelled by the broker (such as the queue is deleted), so reopen the
      // channel to declare the queue again.
      if (this.#channel === channel) {
        this.#toDisconnected();
      }
      return;
    }
    const handler = this.#msgHandler;
    const msg = new AmqpMessage(channel, raw);
    if (!handler) {
      msg.nack().catch(() => {});
      return;
    }
    try {
      const result = handler(this, msg);
      if (result && typeof result.catch === DataTypes.Function) {
        result.catch((err) => emitError(this, err));
      }
    } catch (err) {
      emitError(this, err);
    }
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
  /** @type {AmqpConnection} */
  #conn;
  /**
   * The queue is started by `connect()` and not closed.
   *
   * @type {boolean}
   */
  #running;
  /**
   * Processing `#open()`.
   *
   * @type {boolean}
   */
  #opening;
  /** @type {?NodeJS.Timeout} */
  #timer;
  /** @type {?amqplib.Channel|?amqplib.ConfirmChannel} */
  #channel;
  /** @type {Map<number, PendingConfirm>} */
  #confirms;
  /** @type {number} */
  #seq;
  /** @type {?AmqpQueueMsgHandler} */
  #msgHandler;
  /** @type {function} */
  #onConnStatusBound;
}

/**
 * To remove listeners and close the channel without waiting. The channel may have been closed.
 *
 * @param {amqplib.Channel} channel
 */
function discardChannel(channel) {
  channel.removeAllListeners();
  channel.on(Events.Error, () => {});
  try {
    channel.close().catch(() => {});
  } catch (_e) {}
}

/**
 * To get the string headers except the internal sequence header.
 *
 * @param {?Object} headers
 * @returns {Array<Array<string>>}
 */
function getHeaders(headers) {
  if (!headers) {
    return [];
  }
  const result = [];
  for (const [name, value] of Object.entries(headers)) {
    if (name === SEQ_HEADER) {
      continue;
    }
    if (typeof value === DataTypes.String) {
      result.push([name, value]);
    } else if (value instanceof Buffer) {
      result.push([name, value.toString()]);
    }
  }
  return result;
}

module.exports = {
  AmqpQueue,
};
