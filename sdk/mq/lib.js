'use strict';

/**
 * Types of application/network managers.
 *
 * Messages are sent with the format of `Options.format`. Received messages are decoded by their
 * content types, so the managers can receive both JSON and Protobuf messages.
 *
 * The trace context of the active context of sending functions is propagated with message headers,
 * and receiving handlers run in the consumer span of the message. These work only after setting up
 * the OpenTelemetry tracer provider, the context manager and the propagator such as
 * `telemetry.init()`.
 *
 * @module sylvia-iot-sdk/mq/lib
 */

const gmq = require('general-mq');

/**
 * Detail queue connection status.
 *
 * @typedef {Object} DataMqStatus
 * @property {Status} uldata
 * @property {Status} dldata
 * @property {Status} dldataResp
 * @property {Status} dldataResult
 * @property {Status} ctrl
 */

/**
 * The options of the application/network manager.
 *
 * @typedef {Object} Options
 * @property {string} [unitId] The associated unit ID of the application/network. Empty or undefined
 *           for public network.
 * @property {string} [unitCode] The associated unit code of the application/network. Empty or
 *           undefined for public network.
 * @property {string} id The associated application/network ID.
 * @property {string} name The associated application/network code.
 * @property {number} [prefetch=100] AMQP prefetch option and MQTT receive maximum option. Zero uses
 *           the default value.
 * @property {boolean} [persistent=false] AMQP persistent option.
 * @property {string} [sharedPrefix] MQTT shared queue prefix option.
 * @property {Format} [format='json'] The message format sent to the broker. Messages from the
 *           broker are decoded by their content types.
 * @property {Object} [tlsOptions] TLS options of `tls.connect()` for the connection. The
 *           connection is shared by managers with the same host (and the prefetch for MQTT), so
 *           the options of the first manager are used.
 */

/**
 * @typedef {Object} CtrlAddDevice
 * @property {string} networkAddr
 */

/**
 * @typedef {Object} CtrlAddDeviceBulk
 * @property {string[]} networkAddrs
 */

/**
 * @typedef {Object} CtrlAddDeviceRange
 * @property {string} startAddr
 * @property {string} endAddr
 */

/**
 * @typedef {Object} CtrlDelDevice
 * @property {string} networkAddr
 */

/**
 * @typedef {Object} CtrlDelDeviceBulk
 * @property {string[]} networkAddrs
 */

/**
 * @typedef {Object} CtrlDelDeviceRange
 * @property {string} startAddr
 * @property {string} endAddr
 */
/**
 * The connection object with reference count for pool management. The connection pool is a
 * `Map<string, Connection>` and the key is the host URI (and the prefetch for MQTT).
 *
 * @class Connection
 */
class Connection {
  /**
   * @param {AmqpConnection|MqttConnection} conn
   * @throws {Error} Wrong arguments.
   */
  constructor(conn) {
    if (!(conn instanceof gmq.AmqpConnection) && !(conn instanceof gmq.MqttConnection)) {
      throw Error('invalid `conn`');
    }

    this.conn = conn;
    this.count = 0;
  }

  /** @type {AmqpConnection|MqttConnection} */
  conn;
  /**
   * Reference count.
   *
   * @type {number}
   */
  count;
}

module.exports = {
  Connection,
};
