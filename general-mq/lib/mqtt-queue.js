'use strict';

const { EventEmitter } = require('events');

const { MqttConnection, fromUserProperties } = require('./mqtt-connection');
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

/**
 * Queue error event. This is emitted only when there are listeners.
 *
 * @event MqttQueue#error
 * @type {Error}
 */

/**
 * Queue status event.
 *
 * @event MqttQueue#status
 * @type {Status}
 */

/**
 * The received message.
 *
 * @class MqttMessage
 */
class MqttMessage {
  /**
   * @private
   * @param {Buffer} payload
   * @param {Object} packet The PUBLISH packet of mqtt.js.
   * @param {?function} ack The function to acknowledge the packet.
   */
  constructor(payload, packet, ack) {
    this.#ack = ack;
    const props = packet.properties || {};
    this.payload = payload;
    this.contentType = props.contentType || null;
    this.headers = fromUserProperties(props.userProperties);
  }

  /**
   * Use this if the message is processed successfully.
   *
   * @async
   * @returns {Promise<void>}
   */
  async ack() {
    if (this.#ack) {
      this.#ack();
    }
  }

  /**
   * MQTT has no negative acknowledgement to requeue messages, so this acknowledges and drops the
   * message to release the receive quota.
   *
   * @async
   * @returns {Promise<void>}
   */
  async nack() {
    if (this.#ack) {
      this.#ack();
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
   * The headers (name/value pairs) of the message. These are MQTT 5 user properties.
   *
   * @type {Array<Array<string>>}
   */
  headers;
  /** @type {?function} */
  #ack;
}

/**
 * Message handler. Receivers **MUST** call `msg.ack()` or `msg.nack()` for every message.
 *
 * @callback MqttQueueMsgHandler
 * @param {MqttQueue} queue The relative queue that receives the incoming message.
 * @param {MqttMessage} msg The incoming message.
 */

/**
 * Manages an MQTT queue.
 *
 * @class MqttQueue
 * @fires MqttQueue#error
 * @fires MqttQueue#status
 */
class MqttQueue extends EventEmitter {
  /**
   * @constructor
   * @param {Object} opts The queue options.
   *   @param {string} opts.name The queue name that is used to map a MQTT topic. The pattern is
   *          `^[a-z0-9_-]+([\.]{1}[a-z0-9_-]+)*$`.
   *   @param {boolean} opts.isRecv `true` for the receiver and `false` for the sender.
   *   @param {boolean} opts.reliable Reliable by using QoS 1.
   *   @param {boolean} opts.broadcast `true` for broadcast and `false` for unicast.
   *   @param {number} [opts.reconnectMillis=1000] Time in milliseconds from disconnection to
   *          reconnection. Zero uses the default value.
   *   @param {string} [opts.sharedPrefix] OPTIONAL when `isRecv=true`. This is used for unicast.
   *   @param {number} [opts.confirmTimeoutMillis=10000] Time in milliseconds to wait for the
   *          PUBACK of reliable senders. Zero uses the default value.
   * @param {MqttConnection} conn The MQTT connection.
   * @throws {Error} Wrong arguments.
   */
  constructor(opts, conn) {
    super();

    if (!opts || typeof opts !== DataTypes.Object || Array.isArray(opts)) {
      throw Error('`opts` is not an object');
    } else if (!(conn instanceof MqttConnection)) {
      throw Error('`conn` is not a `MqttConnection` object');
    } else if (typeof opts.name !== DataTypes.String || !QueuePattern.test(opts.name)) {
      throw Error('`name` is not match pattern `^[a-z0-9_-]+([\\.]{1}[a-z0-9_-]+)*$`');
    } else if (typeof opts.isRecv !== DataTypes.Boolean) {
      throw Error('`isRecv` is not boolean');
    } else if (typeof opts.reliable !== DataTypes.Boolean) {
      throw Error('`reliable` is not boolean');
    } else if (typeof opts.broadcast !== DataTypes.Boolean) {
      throw Error('`broadcast` is not boolean');
    } else if (
      opts.sharedPrefix !== undefined &&
      opts.sharedPrefix !== null &&
      typeof opts.sharedPrefix !== DataTypes.String
    ) {
      throw Error('`sharedPrefix` must be a string');
    }
    validateUint(opts.reconnectMillis, 'reconnectMillis');
    validateUint(opts.confirmTimeoutMillis, 'confirmTimeoutMillis');

    this.#opts = {
      name: opts.name,
      isRecv: opts.isRecv,
      reliable: opts.reliable,
      broadcast: opts.broadcast,
      reconnectMillis: opts.reconnectMillis || DEF_RECONN,
      sharedPrefix: opts.sharedPrefix || null,
      confirmTimeoutMillis: opts.confirmTimeoutMillis || DEF_CONFIRM_TIMEOUT,
    };
    this.#topic =
      this.#opts.isRecv && !this.#opts.broadcast && this.#opts.sharedPrefix
        ? `${this.#opts.sharedPrefix}${this.#opts.name}`
        : this.#opts.name;
    this.#status = Status.Closed;
    this.#conn = conn;
    this.#running = false;
    this.#subscribing = false;
    this.#timer = null;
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
   * @param {MqttQueueMsgHandler} handler
   * @throws {Error} Wrong arguments.
   */
  setMsgHandler(handler) {
    if (typeof handler !== DataTypes.Function) {
      throw Error('the handler is not a function');
    }
    this.#msgHandler = handler;
  }

  /**
   * To connect to the message queue. The `MqttQueue` will report status with Status and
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
    this.#subscribe();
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

    let err;
    if (this.#opts.isRecv) {
      this.#conn.removePacketHandler(this.#opts.name);
      await this.#conn.unsubscribe(this.#topic).catch((e) => (err = e));
    }
    this.#setStatus(Status.Closed);
    if (err) {
      throw new SdkError(err.message, { cause: err });
    }
  }

  /**
   * To check if the message can be sent without exceeding the maximum packet size. This can be
   * used before sending the message in the background.
   *
   * @param {number} payloadLen The payload size in bytes.
   * @param {MsgProps} [props] The message properties.
   * @throws {Error} Wrong arguments.
   * @throws {GmqError} `PacketTooLarge`.
   */
  checkMsgSize(payloadLen, props) {
    if (!Number.isInteger(payloadLen) || payloadLen < 0) {
      throw Error('`payloadLen` is not a non-negative integer');
    }
    const msgProps = normalizeProps(props);
    const size = publishPacketSize(
      Buffer.byteLength(this.#topic),
      propsLen(msgProps),
      payloadLen,
      this.#opts.reliable,
    );
    if (size > this.#conn.maxOutgoingSize()) {
      throw new GmqError(Errors.PacketTooLarge);
    }
  }

  /**
   * To send a message (for senders only). The reliable queue waits for the PUBACK.
   *
   * @async
   * @param {Buffer} payload The raw data to be sent.
   * @param {MsgProps} [props] The message properties.
   * @returns {Promise<void>}
   * @throws {Error} Wrong arguments.
   * @throws {GmqError} `QueueIsReceiver`, `PacketTooLarge`, `NotConnected`, `Nacked`,
   *         `Unroutable`, `ConfirmTimeout` or `ConnectionLost`.
   */
  async sendMsg(payload, props) {
    if (!(payload instanceof Buffer)) {
      throw Error('`payload` is not a Buffer');
    }
    const msgProps = normalizeProps(props);
    if (this.#opts.isRecv) {
      throw new GmqError(Errors.QueueIsReceiver);
    }
    // Oversized packets close the connection and the messages pending in the connection will be
    // lost.
    this.checkMsgSize(payload.length, msgProps);
    if (this.#status !== Status.Connected) {
      throw new GmqError(Errors.NotConnected);
    }
    await this.#conn.publish(this.#topic, payload, msgProps, {
      reliable: this.#opts.reliable,
      broadcast: this.#opts.broadcast,
      confirmTimeoutMillis: this.#opts.confirmTimeoutMillis,
    });
  }

  /**
   * Use this if the message is processed successfully. This is the same as `msg.ack()`.
   *
   * @async
   * @param {MqttMessage} msg
   * @returns {Promise<void>}
   * @throws {Error} Wrong arguments.
   */
  async ack(msg) {
    if (!(msg instanceof MqttMessage)) {
      throw Error('`msg` is not an MqttMessage');
    }
    await msg.ack();
  }

  /**
   * This is the same as `msg.nack()`. MQTT acknowledges and drops the message.
   *
   * @async
   * @param {MqttMessage} msg
   * @returns {Promise<void>}
   * @throws {Error} Wrong arguments.
   */
  async nack(msg) {
    if (!(msg instanceof MqttMessage)) {
      throw Error('`msg` is not an MqttMessage');
    }
    await msg.nack();
  }

  /**
   * To subscribe the topic for receivers.
   */
  async #subscribe() {
    if (!this.#running || this.#status !== Status.Connecting || this.#subscribing) {
      return;
    }
    if (this.#conn.status() !== Status.Connected) {
      // Wait for the connected status of the connection.
      return;
    }

    if (this.#opts.isRecv) {
      this.#subscribing = true;
      this.#conn.addPacketHandler(this.#opts.name, this.#onPacket.bind(this));
      try {
        await this.#conn.subscribe(this.#topic, this.#opts.reliable ? 1 : 0);
      } catch (err) {
        this.#subscribing = false;
        if (this.#running && this.#status === Status.Connecting) {
          this.#conn.removePacketHandler(this.#opts.name);
          emitError(this, err);
          clearTimeout(this.#timer);
          this.#timer = setTimeout(() => {
            this.#timer = null;
            this.#subscribe();
          }, this.#opts.reconnectMillis);
        }
        return;
      }
      this.#subscribing = false;
    }

    if (!this.#running || this.#status !== Status.Connecting) {
      return;
    }
    this.#setStatus(Status.Connected);
  }

  /**
   * To handle `MqttConnection` status change events.
   *
   * @param {Status} status The latest status of the relative `MqttConnection`.
   */
  #onConnStatus(status) {
    if (status === Status.Connected) {
      this.#subscribe();
    } else if (this.#status === Status.Connected) {
      this.#setStatus(Status.Connecting);
    }
  }

  /**
   * The packet handler for the connection.
   *
   * @param {Buffer} payload
   * @param {Object} packet
   * @param {?function} ack
   */
  #onPacket(payload, packet, ack) {
    const handler = this.#msgHandler;
    if (!handler) {
      if (ack) {
        ack();
      }
      return;
    }
    const msg = new MqttMessage(payload, packet, ack);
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
  /** @type {string} */
  #topic;
  /** @type {Status} */
  #status;
  /** @type {MqttConnection} */
  #conn;
  /**
   * The queue is started by `connect()` and not closed.
   *
   * @type {boolean}
   */
  #running;
  /**
   * Processing `#subscribe()`.
   *
   * @type {boolean}
   */
  #subscribing;
  /** @type {?NodeJS.Timeout} */
  #timer;
  /** @type {?MqttQueueMsgHandler} */
  #msgHandler;
  /** @type {function} */
  #onConnStatusBound;
}

/**
 * To calculate the length of the properties in the same way as the MQTT 5 encoding.
 *
 * @param {{contentType: ?string, headers: Array<Array<string>>}} props
 * @returns {number}
 */
function propsLen(props) {
  // Content type: identifier (1 byte) + string length (2 bytes) + string.
  const contentTypeLen = props.contentType ? 1 + 2 + Buffer.byteLength(props.contentType) : 0;
  // User property: identifier (1 byte) + key length (2 bytes) + key + value length (2 bytes) +
  // value.
  let headersLen = 0;
  for (const [name, value] of props.headers) {
    headersLen += 1 + 2 + Buffer.byteLength(name) + 2 + Buffer.byteLength(value);
  }
  return contentTypeLen + headersLen;
}

/**
 * To calculate the size of the PUBLISH packet.
 *
 * @param {number} topicLen
 * @param {number} propsLength
 * @param {number} payloadLen
 * @param {boolean} reliable
 * @returns {number}
 */
function publishPacketSize(topicLen, propsLength, payloadLen, reliable) {
  // Topic length (2 bytes) + topic + packet identifier (QoS > 0) + properties length + properties
  // + payload.
  const len = 2 + topicLen + varIntLen(propsLength) + propsLength + payloadLen + (reliable ? 2 : 0);
  // Fixed header (1 byte) + the Remaining Length field.
  return 1 + varIntLen(len) + len;
}

/**
 * The number of bytes of a variable byte integer.
 *
 * @param {number} value
 * @returns {number}
 */
function varIntLen(value) {
  if (value < 128) {
    return 1;
  } else if (value < 16384) {
    return 2;
  } else if (value < 2097152) {
    return 3;
  }
  return 4;
}

module.exports = {
  MqttQueue,
};
