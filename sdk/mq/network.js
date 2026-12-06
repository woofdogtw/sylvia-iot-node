'use strict';

const { DataTypes, Status } = require('general-mq').constants;

const { CtrlOp, Errors, Format } = require('./constants');
const {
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
} = require('../lib/mq');
const {
  sylvia_iot: {
    sdk: { v1: msg },
  },
} = require('./msg/sylvia-iot-sdk');

/**
 * Uplink data from network to broker.
 *
 * @typedef {Object} NetUlData
 * @property {Date} time
 * @property {string} networkAddr
 * @property {Buffer} data
 * @property {Object} [extension]
 */

/**
 * Downlink data from broker to network.
 *
 * @typedef {Object} NetDlData
 * @property {string} dataId
 * @property {Date} pub
 * @property {number} expiresIn
 * @property {string} networkAddr
 * @property {Buffer} data
 * @property {Object} [extension]
 */

/**
 * Downlink data result when processing or completing data transfer to the device.
 *
 * @typedef {Object} NetDlDataResult
 * @property {string} dataId
 * @property {number} status
 * @property {string} [message]
 */

/**
 * Network control message from broker to network.
 *
 * @typedef {Object} NetCtrlMsg
 * @property {CtrlOp} operation
 * @property {Date} time
 * @property {CtrlAddDevice|CtrlAddDeviceBulk|CtrlAddDeviceRange|CtrlDelDevice|CtrlDelDeviceBulk|CtrlDelDeviceRange} new
 */

/**
 * The handler of the `NetworkMgr`. Data handlers run in the consumer span of the message, so
 * sending data in handlers continues the trace.
 *
 * @typedef {Object} NetMgrHandler
 * @property {function(NetworkMgr, MgrStatus)} onStatusChange Fired when one of the manager's
 *           queues encounters a state change.
 * @property {function(NetworkMgr, Error)} [onError] Fired when a queue error occurs.
 * @property {function(NetworkMgr, NetDlData): Promise} onDlData Fired when a `NetDlData` data is
 *           received. Reject (throw) will NACK the data. The data may will be received again
 *           depending on the protocol (such as AMQP).
 * @property {function(NetworkMgr, NetCtrlMsg): Promise} onCtrl Fired when a `NetCtrlMsg` data is
 *           received. Reject (throw) will NACK the data.
 */

const QUEUE_PREFIX = 'broker.network';

/** The operations of the protobuf `NetworkCtrl.operation` oneof. */
const PB_CTRL_OPS = {
  addDevice: CtrlOp.AddDevice,
  addDeviceBulk: CtrlOp.AddDeviceBulk,
  addDeviceRange: CtrlOp.AddDeviceRange,
  delDevice: CtrlOp.DelDevice,
  delDeviceBulk: CtrlOp.DelDeviceBulk,
  delDeviceRange: CtrlOp.DelDeviceRange,
};

/**
 * The manager for network queues.
 *
 * @class NetworkMgr
 */
class NetworkMgr {
  /**
   * The connection is created (or shared from the pool) and the queues are connected
   * automatically.
   *
   * @param {Map<string, Connection>} connPool
   * @param {URL|string} hostUri
   * @param {Options} opts
   * @param {NetMgrHandler} handler
   * @throws {Error} Wrong arguments.
   */
  constructor(connPool, hostUri, opts, handler) {
    const uri = validateMgrArgs(connPool, hostUri, opts, handler, ['onDlData', 'onCtrl']);

    const { conn, key } = getConnection(connPool, uri, opts);
    const queues = newDataQueues(conn, opts, QUEUE_PREFIX, true);

    this.#opts = { ...opts, format: opts.format || Format.Json };
    this.#connPool = connPool;
    this.#connKey = key;
    this.#uldata = queues.uldata;
    this.#dldata = queues.dldata;
    this.#dldataResult = queues.dldataResult;
    this.#ctrl = queues.ctrl;
    this.#queues = [this.#uldata, this.#dldata, this.#dldataResult, this.#ctrl];
    this.#state = new MgrState(this, handler, this.#queues);

    const msgHandlers = new Map([
      [this.#dldata, (q, m) => handleMessage(q, m, decodeDlData, (d) => handler.onDlData(this, d))],
      [this.#ctrl, (q, m) => handleMessage(q, m, decodeCtrl, (d) => handler.onCtrl(this, d))],
    ]);
    watchQueues(this.#state, this.#queues, msgHandlers);
    for (const queue of this.#queues) {
      queue.connect();
    }
    conn.count += this.#queues.length;
  }

  /**
   * @returns {string} The associated unit ID of the network.
   */
  unitId() {
    return this.#opts.unitId;
  }

  /**
   * @returns {string} The associated unit code of the network.
   */
  unitCode() {
    return this.#opts.unitCode;
  }

  /**
   * @returns {string} The network ID.
   */
  id() {
    return this.#opts.id;
  }

  /**
   * @returns {string} The network code.
   */
  name() {
    return this.#opts.name;
  }

  /**
   * @returns {MgrStatus} Manager status.
   */
  status() {
    return this.#state.status();
  }

  /**
   * To wait for `Ready`.
   *
   * @async
   * @param {number} [timeoutMillis] Zero or `undefined` means no timeout.
   * @returns {Promise<void>}
   * @throws {GmqError} `ConnectTimeout` for the timeout or `NotConnected` for closing.
   */
  waitReady(timeoutMillis) {
    return this.#state.waitReady(timeoutMillis);
  }

  /**
   * @returns {DataMqStatus} Detail status of each message queue. Please ignore `dldataResp`.
   */
  mqStatus() {
    return {
      uldata: this.#uldata.status(),
      dldata: this.#dldata.status(),
      dldataResp: Status.Closed,
      dldataResult: this.#dldataResult.status(),
      ctrl: this.#ctrl.status(),
    };
  }

  /**
   * To close the manager queues.
   * The underlying connection will be closed when there are no queues use it.
   *
   * @async
   * @returns {Promise<void>}
   * @throws {SdkError}
   */
  async close() {
    await closeQueues(this.#state, this.#queues, this.#connPool, this.#connKey);
  }

  /**
   * Send uplink data `NetUlData` to the broker. The data is sent in the background after checking
   * the message size, and errors such as `PacketTooLarge` are thrown immediately.
   *
   * The trace context of the active context is propagated with message headers.
   *
   * @param {NetUlData} data
   * @throws {Error} Wrong arguments.
   * @throws {GmqError} `PacketTooLarge`.
   */
  sendUlData(data) {
    if (!data || typeof data !== DataTypes.Object || Array.isArray(data)) {
      throw Error('`data` is not an object');
    } else if (!(data.time instanceof Date) || Number.isNaN(data.time.getTime())) {
      throw Error('`data.time` is not a Date');
    } else if (!data.networkAddr || typeof data.networkAddr !== DataTypes.String) {
      throw Error(Errors.ErrParamNetDev);
    } else if (!(data.data instanceof Buffer)) {
      throw Error('`data.data` is not a Buffer');
    }
    validateExtension(data.extension, 'data.extension');

    let payload;
    if (this.#opts.format === Format.Protobuf) {
      const uldata = { time: data.time.getTime(), networkAddr: data.networkAddr, data: data.data };
      if (data.extension) {
        uldata.extension = jsonToBytes(data.extension);
      }
      payload = Buffer.from(msg.NetworkUlData.encode(uldata).finish());
    } else {
      payload = Buffer.from(
        JSON.stringify({
          time: data.time.toISOString(),
          networkAddr: data.networkAddr,
          data: data.data.toString('hex'),
          extension: data.extension || undefined,
        }),
      );
    }
    sendMsg(this.#uldata, this.#opts.format, payload);
  }

  /**
   * Send downlink result data `NetDlDataResult` to the broker. The data is sent in the background
   * after checking the message size, and errors such as `PacketTooLarge` are thrown immediately.
   *
   * The trace context of the active context is propagated with message headers.
   *
   * @param {NetDlDataResult} data
   * @throws {Error} Wrong arguments.
   * @throws {GmqError} `PacketTooLarge`.
   */
  sendDlDataResult(data) {
    if (!data || typeof data !== DataTypes.Object || Array.isArray(data)) {
      throw Error('`data` is not an object');
    } else if (!data.dataId || typeof data.dataId !== DataTypes.String) {
      throw Error(Errors.ErrParamDataId);
    } else if (!Number.isInteger(data.status)) {
      throw Error('`data.status` is not an integer');
    }
    optionalString(data.message, 'data.message');

    let payload;
    if (this.#opts.format === Format.Protobuf) {
      const result = { dataId: data.dataId, status: data.status };
      if (data.message) {
        result.message = data.message;
      }
      payload = Buffer.from(msg.DlDataResult.encode(result).finish());
    } else {
      payload = Buffer.from(
        JSON.stringify({
          dataId: data.dataId,
          status: data.status,
          message: data.message || undefined,
        }),
      );
    }
    sendMsg(this.#dldataResult, this.#opts.format, payload);
  }

  /** @type {Options} */
  #opts;
  /**
   * Information for delete connection automatically.
   *
   * @type {Map<string, Connection>}
   */
  #connPool;
  /**
   * Information for delete connection automatically.
   *
   * @type {string}
   */
  #connKey;
  /** @type {AmqpQueue|MqttQueue} */
  #uldata;
  /** @type {AmqpQueue|MqttQueue} */
  #dldata;
  /** @type {AmqpQueue|MqttQueue} */
  #dldataResult;
  /** @type {AmqpQueue|MqttQueue} */
  #ctrl;
  /** @type {Array<AmqpQueue|MqttQueue>} */
  #queues;
  /** @type {MgrState} */
  #state;
}

/**
 * @param {Buffer} payload
 * @param {Format} format
 * @returns {NetDlData}
 * @throws {Error} Invalid data.
 */
function decodeDlData(payload, format) {
  if (format === Format.Protobuf) {
    const data = msg.NetworkDlData.decode(payload);
    return {
      dataId: data.dataId,
      pub: new Date(toNumber(data.pub)),
      expiresIn: toNumber(data.expiresIn),
      networkAddr: data.networkAddr,
      data: Buffer.from(data.data),
      extension: Object.hasOwn(data, 'extension') ? bytesToJson(data.extension) : undefined,
    };
  }

  const data = JSON.parse(payload.toString());
  if (!Number.isInteger(data.expiresIn)) {
    throw Error('`expiresIn` is not an integer');
  }
  return {
    dataId: requireString(data.dataId, 'dataId'),
    pub: parseTime(data.pub),
    expiresIn: data.expiresIn,
    networkAddr: requireString(data.networkAddr, 'networkAddr'),
    data: parseHex(data.data),
    extension: validJsonObject(data.extension),
  };
}

/**
 * @param {Buffer} payload
 * @param {Format} format
 * @returns {NetCtrlMsg}
 * @throws {Error} Invalid data.
 */
function decodeCtrl(payload, format) {
  if (format === Format.Protobuf) {
    const data = msg.NetworkCtrl.decode(payload);
    const operation = PB_CTRL_OPS[data.operation];
    if (!operation) {
      throw Error('unknown operation');
    }
    return {
      operation,
      time: new Date(toNumber(data.time)),
      new: ctrlNew(operation, data[data.operation]),
    };
  }

  const data = JSON.parse(payload.toString());
  if (!Object.values(CtrlOp).includes(data.operation)) {
    throw Error('unknown operation');
  }
  return {
    operation: data.operation,
    time: parseTime(data.time),
    new: ctrlNew(data.operation, data.new),
  };
}

/**
 * To validate and copy the content of the control message.
 *
 * @param {CtrlOp} operation
 * @param {Object} value
 * @returns {Object}
 * @throws {Error} Invalid data.
 */
function ctrlNew(operation, value) {
  if (!value || typeof value !== DataTypes.Object) {
    throw Error('`new` is not an object');
  }
  switch (operation) {
    case CtrlOp.AddDevice:
    case CtrlOp.DelDevice:
      return { networkAddr: requireString(value.networkAddr, 'networkAddr') };
    case CtrlOp.AddDeviceBulk:
    case CtrlOp.DelDeviceBulk:
      if (!Array.isArray(value.networkAddrs)) {
        throw Error('`networkAddrs` is not an array');
      }
      return { networkAddrs: value.networkAddrs.map((a) => requireString(a, 'networkAddrs')) };
    default:
      return {
        startAddr: requireString(value.startAddr, 'startAddr'),
        endAddr: requireString(value.endAddr, 'endAddr'),
      };
  }
}

module.exports = {
  NetworkMgr,
};
