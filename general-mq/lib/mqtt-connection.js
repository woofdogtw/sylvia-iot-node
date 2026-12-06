'use strict';

const { EventEmitter } = require('events');
const { URL } = require('url');

const mqtt = require('mqtt');

const { DataTypes, Errors, Events, QueuePattern, Status } = require('./constants');
const {
  GmqError,
  SdkError,
  emitError,
  randomString,
  validateTimeout,
  validateTlsOptions,
  validateUint,
  waitConnected,
} = require('./lib');

const DEF_URI = 'mqtt://localhost';
const DEF_CONN_TIMEOUT = 3000;
const DEF_RECONN = 1000;
const DEF_MAX_PACKET_SIZE = 1024 * 1024;
const KEEPALIVE_SECS = 60;
/** The session expiry interval of persistent sessions (never expire). */
const PERSISTENT_EXPIRY = 0xffffffff;
const CLIENT_ID_PATTERN = /^[0-9A-Za-z-]{1,23}$/;
/** PUBACK reason code of MQTT 5: No matching subscribers. */
const REASON_NO_MATCHING_SUBSCRIBERS = 0x10;

/**
 * The error that is passed to the `customHandleAcks` callback of mqtt.js to continue processing
 * the next packet without sending PUBACK. The PUBACK is sent by `ack()` of the message later.
 *
 * mqtt.js processes incoming packets one at a time and waits for the callback before processing
 * the next packet (including PUBACK, SUBACK and PINGRESP). Delaying the callback until the message
 * is acknowledged blocks the whole connection, so general-mq uses this error to release the packet
 * immediately and sends PUBACK with `_sendPacket()` of mqtt.js. Both rely on the internal
 * behavior of mqtt.js, so the version of mqtt.js is pinned and covered by tests.
 */
const DEFER_ACK = new Error('general-mq defers the acknowledgement');

/**
 * Connection error event. This is emitted only when there are listeners.
 *
 * @event MqttConnection#error
 * @type {Error}
 */

/**
 * Connection status event.
 *
 * @event MqttConnection#status
 * @type {Status}
 */

/**
 * The packet handler of a receiver queue.
 *
 * @private
 * @callback PacketHandler
 * @param {Buffer} payload The packet payload.
 * @param {Object} packet The PUBLISH packet of mqtt.js.
 * @param {?function} ack The function to acknowledge the QoS 1 packet. `null` for QoS 0.
 */

/**
 * Manages an MQTT connection.
 *
 * @class MqttConnection
 * @fires MqttConnection#error
 * @fires MqttConnection#status
 */
class MqttConnection extends EventEmitter {
  /**
   * @constructor
   * @param {Object} [opts] The connection options.
   *   @param {string} [opts.uri='mqtt://localhost'] Connection URI. Use
   *          `mqtt|mqtts://username:password@host:port` format.
   *   @param {number} [opts.connectTimeoutMillis=3000] Connection timeout in milliseconds. Zero
   *          uses the default value.
   *   @param {number} [opts.reconnectMillis=1000] Time in milliseconds from disconnection to
   *          reconnection. Zero uses the default value.
   *   @param {string} [opts.clientId] Client identifier with the pattern `^[0-9A-Za-z-]{1,23}$`.
   *          Default uses a random client identifier.
   *   @param {boolean} [opts.cleanSession=true] Clean session flag. `false` keeps the session in
   *          the broker for reconnection. The first connection always starts a new session
   *          because the local session state is in memory. This is NOT stable.
   *   @param {number} [opts.maxPacketSize=1048576] Maximum packet size in bytes for both incoming
   *          and outgoing packets. The outgoing limit is also limited by the broker. Zero uses the
   *          default value.
   *   @param {number} [opts.receiveMaximum] The maximum number of received QoS 1 messages that
   *          are not acknowledged. The broker stops sending messages until the receivers call
   *          `ack()`. Default or zero uses the broker limit.
   *   @param {tls.ConnectionOptions} [opts.tlsOptions] TLS options for `mqtts` such as `ca`,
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
    let uri = new URL(DEF_URI);
    if (opts.uri !== undefined) {
      if (!opts.uri || typeof opts.uri !== DataTypes.String) {
        throw Error('`uri` is not a string');
      } else if (!URL.canParse(opts.uri)) {
        throw Error('`uri` is not a valid URI');
      }
      uri = new URL(opts.uri);
      if (uri.protocol !== 'mqtt:' && uri.protocol !== 'mqtts:') {
        throw Error('`uri` scheme only support `mqtt` and `mqtts`');
      } else if (!uri.hostname) {
        throw Error('`uri` has no host');
      }
    }
    validateUint(opts.connectTimeoutMillis, 'connectTimeoutMillis');
    validateUint(opts.reconnectMillis, 'reconnectMillis');
    if (
      opts.clientId !== undefined &&
      (typeof opts.clientId !== DataTypes.String || !CLIENT_ID_PATTERN.test(opts.clientId))
    ) {
      throw Error('`clientId` is not match pattern `^[0-9A-Za-z-]{1,23}$`');
    } else if (opts.cleanSession !== undefined && typeof opts.cleanSession !== DataTypes.Boolean) {
      throw Error('`cleanSession` is not a boolean');
    }
    validateUint(opts.maxPacketSize, 'maxPacketSize', 0xffffffff);
    validateUint(opts.receiveMaximum, 'receiveMaximum', 65535);
    validateTlsOptions(opts.tlsOptions);

    const maxPacketSize = opts.maxPacketSize || DEF_MAX_PACKET_SIZE;
    this.#opts = {
      protocol: uri.protocol === 'mqtts:' ? 'mqtts' : 'mqtt',
      // Remove brackets of IPv6 addresses.
      host: uri.hostname.replace(/^\[(.*)\]$/, '$1'),
      port: uri.port ? Number.parseInt(uri.port, 10) : uri.protocol === 'mqtts:' ? 8883 : 1883,
      username: decodeURIComponent(uri.username),
      password: decodeURIComponent(uri.password),
      connectTimeoutMillis: opts.connectTimeoutMillis || DEF_CONN_TIMEOUT,
      reconnectMillis: opts.reconnectMillis || DEF_RECONN,
      clientId: opts.clientId || `general-mq-${randomString(12)}`,
      cleanSession: opts.cleanSession !== false,
      maxPacketSize,
      receiveMaximum: opts.receiveMaximum || 0,
      tlsOptions: opts.tlsOptions ? { ...opts.tlsOptions } : null,
    };
    this.#status = Status.Closed;
    this.#client = null;
    this.#maxOutgoingSize = maxPacketSize;
    this.#sessionGen = 0;
    this.#packetHandlers = new Map();
    this.#confirms = new Set();
    this.#pubackReasons = new Map();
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
   * To connect to the message broker. The `MqttConnection` will report status with Status and
   * reconnect automatically.
   */
  connect() {
    if (this.#client) {
      return;
    }
    this.#setStatus(Status.Connecting);

    const o = this.#opts;
    const properties = { maximumPacketSize: o.maxPacketSize };
    if (o.receiveMaximum > 0) {
      properties.receiveMaximum = o.receiveMaximum;
    }
    if (!o.cleanSession) {
      properties.sessionExpiryInterval = PERSISTENT_EXPIRY;
    }
    const options = {
      ...(o.tlsOptions || {}),
      protocol: o.protocol,
      host: o.host,
      hostname: o.host,
      port: o.port,
      protocolVersion: 5,
      clientId: o.clientId,
      // Start a new session because the local session state is empty. Reconnections resume the
      // session after the first CONNACK if `cleanSession` is `false`.
      clean: true,
      keepalive: KEEPALIVE_SECS,
      connectTimeout: o.connectTimeoutMillis,
      reconnectPeriod: o.reconnectMillis,
      // Queues subscribe topics by themselves after connected.
      resubscribe: false,
      queueQoSZero: false,
      properties,
      customHandleAcks: (topic, payload, packet, done) => {
        // Continue processing the next packet without sending PUBACK.
        done(DEFER_ACK);
        this.#onPublish(topic, payload, packet, true);
      },
    };
    if (o.username) {
      options.username = o.username;
    }
    if (o.password) {
      options.password = o.password;
    }

    const client = mqtt.connect(options);
    this.#client = client;
    client.on('connect', (connack) => this.#onConnect(client, connack));
    client.on('close', () => this.#onClose(client));
    client.on('reconnect', () => {
      if (this.#client === client) {
        this.#setStatus(Status.Connecting);
      }
    });
    client.on('error', (err) => {
      if (err !== DEFER_ACK && this.#client === client) {
        emitError(this, err);
      }
    });
    client.on('disconnect', (packet) => {
      if (this.#client === client) {
        const code = (packet.reasonCode || 0).toString(16).padStart(2, '0').toUpperCase();
        emitError(this, new SdkError(`disconnected by the broker with reason code 0x${code}`));
      }
    });
    client.on('message', (topic, payload, packet) => {
      // QoS 1 messages are handled by `customHandleAcks`.
      if (packet.qos === 0) {
        this.#onPublish(topic, payload, packet, false);
      }
    });
    client.on('packetreceive', (packet) => {
      // mqtt.js does not provide the reason code of successful PUBACK packets to the publish
      // callback, so keep it for `publish()`.
      if (packet.cmd === 'puback' && packet.messageId) {
        this.#pubackReasons.set(packet.messageId, packet.reasonCode || 0);
      }
    });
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
   * To close the connection. A clean DISCONNECT is sent if the connection is connected.
   *
   * @async
   * @returns {Promise<void>}
   */
  async close() {
    const client = this.#client;
    if (!client) {
      return;
    }
    this.#client = null;
    this.#setStatus(Status.Closing);
    this.#rejectConfirms();

    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        client.end(true, resolve);
      }, this.#opts.connectTimeoutMillis);
      client.end(false, () => {
        clearTimeout(timer);
        resolve();
      });
    });
    client.removeAllListeners();
    client.on('error', () => {});
    this.#setStatus(Status.Closed);
  }

  /**
   * To add a packet handler for `MqttQueue`.
   *
   * @private
   * @param {string} name The queue name.
   * @param {PacketHandler} handler The packet handler.
   */
  addPacketHandler(name, handler) {
    if (!QueuePattern.test(name)) {
      throw Error('`name` is not a valid queue name');
    } else if (typeof handler !== DataTypes.Function) {
      throw Error('`handler` is not a function');
    }
    this.#packetHandlers.set(name, handler);
  }

  /**
   * To remove a packet handler.
   *
   * @private
   * @param {string} name The queue name.
   */
  removePacketHandler(name) {
    this.#packetHandlers.delete(name);
  }

  /**
   * To get the maximum outgoing packet size in bytes, the smaller one of the option and the
   * broker limit.
   *
   * @private
   * @returns {number}
   */
  maxOutgoingSize() {
    return this.#maxOutgoingSize;
  }

  /**
   * To subscribe the topic and wait for the SUBACK.
   *
   * @private
   * @async
   * @param {string} topic
   * @param {number} qos
   * @returns {Promise<void>}
   * @throws {Error}
   */
  async subscribe(topic, qos) {
    const client = this.#client;
    if (!client || this.#status !== Status.Connected) {
      throw new GmqError(Errors.NotConnected);
    }
    await withTimeout(
      new Promise((resolve, reject) => {
        client.subscribe(topic, { qos }, (err, granted) => {
          if (err) {
            return void reject(err);
          }
          const failed = (granted || []).find((g) => g.qos >= 0x80);
          if (failed) {
            const code = failed.qos.toString(16).toUpperCase();
            return void reject(new SdkError(`subscribe failed with reason code 0x${code}`));
          }
          resolve();
        });
      }),
      this.#opts.connectTimeoutMillis,
    );
  }

  /**
   * To unsubscribe the topic.
   *
   * @private
   * @async
   * @param {string} topic
   * @returns {Promise<void>}
   * @throws {Error}
   */
  async unsubscribe(topic) {
    const client = this.#client;
    if (!client || this.#status !== Status.Connected) {
      return;
    }
    await withTimeout(client.unsubscribeAsync(topic), this.#opts.connectTimeoutMillis);
  }

  /**
   * To publish the message. The reliable message waits for the PUBACK.
   *
   * @private
   * @async
   * @param {string} topic
   * @param {Buffer} payload
   * @param {{contentType: ?string, headers: Array<Array<string>>}} props
   * @param {Object} opts
   *   @param {boolean} opts.reliable
   *   @param {boolean} opts.broadcast
   *   @param {number} opts.confirmTimeoutMillis
   * @returns {Promise<void>}
   * @throws {Error}
   */
  async publish(topic, payload, props, opts) {
    const client = this.#client;
    if (!client || this.#status !== Status.Connected) {
      throw new GmqError(Errors.NotConnected);
    }
    const options = { qos: opts.reliable ? 1 : 0 };
    if (props.contentType || props.headers.length > 0) {
      options.properties = {};
      if (props.contentType) {
        options.properties.contentType = props.contentType;
      }
      if (props.headers.length > 0) {
        options.properties.userProperties = toUserProperties(props.headers);
      }
    }

    if (!opts.reliable) {
      await new Promise((resolve, reject) => {
        client.publish(topic, payload, options, (err) => {
          if (err) {
            return void reject(new SdkError(err.message, { cause: err }));
          }
          resolve();
        });
      });
      return;
    }

    await new Promise((resolve, reject) => {
      const confirm = {
        settle: (err) => {
          if (!this.#confirms.delete(confirm)) {
            return;
          }
          clearTimeout(confirm.timer);
          if (err) {
            reject(err);
          } else {
            resolve();
          }
        },
        timer: setTimeout(
          () => confirm.settle(new GmqError(Errors.ConfirmTimeout)),
          opts.confirmTimeoutMillis,
        ),
      };
      this.#confirms.add(confirm);
      client.publish(topic, payload, options, (err, packet) => {
        if (err) {
          if (err.code >= 0x80) {
            return void confirm.settle(new GmqError(Errors.Nacked));
          }
          return void confirm.settle(new GmqError(Errors.ConnectionLost));
        }
        const messageId = packet && packet.messageId;
        const reason = this.#pubackReasons.get(messageId) || 0;
        this.#pubackReasons.delete(messageId);
        if (reason === REASON_NO_MATCHING_SUBSCRIBERS && !opts.broadcast) {
          return void confirm.settle(new GmqError(Errors.Unroutable));
        }
        confirm.settle(null);
      });
    });
  }

  /**
   * To handle CONNACK.
   *
   * @param {mqtt.MqttClient} client
   * @param {Object} connack
   */
  #onConnect(client, connack) {
    if (this.#client !== client) {
      return;
    }
    if (!connack.sessionPresent) {
      this.#sessionGen++;
    }
    if (!this.#opts.cleanSession) {
      client.options.clean = false;
    }
    const brokerMax = connack.properties && connack.properties.maximumPacketSize;
    this.#maxOutgoingSize =
      brokerMax && brokerMax < this.#opts.maxPacketSize ? brokerMax : this.#opts.maxPacketSize;
    this.#pubackReasons.clear();
    this.#setStatus(Status.Connected);
  }

  /**
   * To handle the closing of the connection.
   *
   * @param {mqtt.MqttClient} client
   */
  #onClose(client) {
    if (this.#client !== client) {
      return;
    }
    this.#rejectConfirms();
    if (this.#status === Status.Connected) {
      // mqtt.js reconnects after `reconnectMillis` and emits `reconnect` for the connecting
      // status.
      this.#setStatus(Status.Disconnected);
    }
  }

  /**
   * To handle PUBLISH packets.
   *
   * @param {string} topic
   * @param {Buffer} payload
   * @param {Object} packet
   * @param {boolean} needAck
   */
  #onPublish(topic, payload, packet, needAck) {
    const client = this.#client;
    const sessionGen = this.#sessionGen;
    let acked = false;
    const ack = needAck
      ? () => {
          if (acked) {
            return;
          }
          acked = true;
          // The PUBACK of the previous session closes the connection.
          if (
            this.#client !== client ||
            this.#status !== Status.Connected ||
            this.#sessionGen !== sessionGen
          ) {
            return;
          }
          client._sendPacket({ cmd: 'puback', messageId: packet.messageId, reasonCode: 0 });
        }
      : null;

    const handler = this.#status === Status.Connected ? this.#packetHandlers.get(topic) : null;
    if (!handler) {
      // Acknowledge to drop the message, or the broker stops sending messages after reaching the
      // receive maximum.
      if (ack) {
        ack();
      }
      return;
    }
    handler(payload, packet, ack);
  }

  /**
   * To reject all pending confirms with `ConnectionLost`.
   */
  #rejectConfirms() {
    for (const confirm of [...this.#confirms]) {
      confirm.settle(new GmqError(Errors.ConnectionLost));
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
  /** @type {?mqtt.MqttClient} */
  #client;
  /** @type {number} */
  #maxOutgoingSize;
  /**
   * The generation of the broker session. It changes when the broker starts a new session.
   *
   * @type {number}
   */
  #sessionGen;
  /** @type {Map<string, PacketHandler>} */
  #packetHandlers;
  /** @type {Set<{settle: function, timer: NodeJS.Timeout}>} */
  #confirms;
  /**
   * Reason codes of received PUBACK packets by message identifiers.
   *
   * @type {Map<number, number>}
   */
  #pubackReasons;
}

/**
 * To convert headers to MQTT 5 user properties of mqtt.js. Values of the same name become an
 * array.
 *
 * @param {Array<Array<string>>} headers
 * @returns {Object}
 */
function toUserProperties(headers) {
  const props = {};
  for (const [name, value] of headers) {
    if (!Object.hasOwn(props, name)) {
      props[name] = value;
    } else if (Array.isArray(props[name])) {
      props[name].push(value);
    } else {
      props[name] = [props[name], value];
    }
  }
  return props;
}

/**
 * To convert MQTT 5 user properties of mqtt.js to headers.
 *
 * @private
 * @param {?Object} props
 * @returns {Array<Array<string>>}
 */
function fromUserProperties(props) {
  if (!props) {
    return [];
  }
  const headers = [];
  for (const [name, value] of Object.entries(props)) {
    if (Array.isArray(value)) {
      for (const v of value) {
        headers.push([name, `${v}`]);
      }
    } else {
      headers.push([name, `${value}`]);
    }
  }
  return headers;
}

/**
 * To wait for the promise with the timeout. Rejects `ConfirmTimeout` after the timeout.
 *
 * @param {Promise} promise
 * @param {number} timeoutMillis
 * @returns {Promise}
 */
function withTimeout(promise, timeoutMillis) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new GmqError(Errors.ConfirmTimeout)), timeoutMillis);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

module.exports = {
  MqttConnection,
  fromUserProperties,
};
