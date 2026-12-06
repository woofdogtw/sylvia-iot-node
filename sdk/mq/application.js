'use strict';

const { DataTypes, Status } = require('general-mq').constants;

const { Errors, Format } = require('./constants');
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
 * Uplink data from broker to application.
 *
 * @typedef {Object} AppUlData
 * @property {string} dataId
 * @property {Date} time
 * @property {Date} pub
 * @property {string} deviceId
 * @property {string} networkId
 * @property {string} networkCode
 * @property {string} networkAddr
 * @property {boolean} isPublic
 * @property {Buffer} data
 * @property {Object} [extension]
 */

/**
 * Downlink data from application to broker.
 *
 * @typedef {Object} AppDlData
 * @property {string} correlationId
 * @property {string} [deviceId]
 * @property {string} [networkCode]
 * @property {string} [networkAddr]
 * @property {Buffer} data
 * @property {Object} [extension]
 */

/**
 * Downlink data response for `AppDlData`.
 *
 * @typedef {Object} AppDlDataResp
 * @property {string} correlationId
 * @property {string} [dataId]
 * @property {string} [error]
 * @property {string} [message]
 */

/**
 * Downlink data result when processing or completing data transfer to the device.
 *
 * @typedef {Object} AppDlDataResult
 * @property {string} dataId
 * @property {number} status
 * @property {string} [message]
 */

/**
 * The handler of the `ApplicationMgr`. Data handlers run in the consumer span of the message, so
 * sending data in handlers continues the trace.
 *
 * @typedef {Object} AppMgrHandler
 * @property {function(ApplicationMgr, MgrStatus)} onStatusChange Fired when one of the manager's
 *           queues encounters a state change.
 * @property {function(ApplicationMgr, Error)} [onError] Fired when a queue error occurs.
 * @property {function(ApplicationMgr, AppUlData): Promise} onUlData Fired when a `AppUlData` data
 *           is received. Reject (throw) will NACK the data. The data may will be received again
 *           depending on the protocol (such as AMQP).
 * @property {function(ApplicationMgr, AppDlDataResp): Promise} onDlDataResp Fired when a
 *           `AppDlDataResp` data is received. Reject (throw) will NACK the data.
 * @property {function(ApplicationMgr, AppDlDataResult): Promise} onDlDataResult Fired when a
 *           `AppDlDataResult` data is received. Reject (throw) will NACK the data.
 */

const QUEUE_PREFIX = 'broker.application';

/**
 * The manager for application queues.
 *
 * @class ApplicationMgr
 */
class ApplicationMgr {
  /**
   * The connection is created (or shared from the pool) and the queues are connected
   * automatically.
   *
   * @param {Map<string, Connection>} connPool
   * @param {URL|string} hostUri
   * @param {Options} opts
   * @param {AppMgrHandler} handler
   * @throws {Error} Wrong arguments.
   */
  constructor(connPool, hostUri, opts, handler) {
    const uri = validateMgrArgs(connPool, hostUri, opts, handler, [
      'onUlData',
      'onDlDataResp',
      'onDlDataResult',
    ]);
    if (!opts.unitId) {
      throw Error('`opts.unitId` cannot be empty for application');
    }

    const { conn, key } = getConnection(connPool, uri, opts);
    const queues = newDataQueues(conn, opts, QUEUE_PREFIX, false);

    this.#opts = { ...opts, format: opts.format || Format.Json };
    this.#connPool = connPool;
    this.#connKey = key;
    this.#uldata = queues.uldata;
    this.#dldata = queues.dldata;
    this.#dldataResp = queues.dldataResp;
    this.#dldataResult = queues.dldataResult;
    this.#queues = [this.#uldata, this.#dldata, this.#dldataResp, this.#dldataResult];
    this.#state = new MgrState(this, handler, this.#queues);

    const msgHandlers = new Map([
      [this.#uldata, (q, m) => handleMessage(q, m, decodeUlData, (d) => handler.onUlData(this, d))],
      [
        this.#dldataResp,
        (q, m) => handleMessage(q, m, decodeDlDataResp, (d) => handler.onDlDataResp(this, d)),
      ],
      [
        this.#dldataResult,
        (q, m) => handleMessage(q, m, decodeDlDataResult, (d) => handler.onDlDataResult(this, d)),
      ],
    ]);
    watchQueues(this.#state, this.#queues, msgHandlers);
    for (const queue of this.#queues) {
      queue.connect();
    }
    conn.count += this.#queues.length;
  }

  /**
   * @returns {string} The associated unit ID of the application.
   */
  unitId() {
    return this.#opts.unitId;
  }

  /**
   * @returns {string} The associated unit code of the application.
   */
  unitCode() {
    return this.#opts.unitCode;
  }

  /**
   * @returns {string} The application ID.
   */
  id() {
    return this.#opts.id;
  }

  /**
   * @returns {string} The application code.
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
   * @returns {DataMqStatus} Detail status of each message queue. Please ignore `ctrl`.
   */
  mqStatus() {
    return {
      uldata: this.#uldata.status(),
      dldata: this.#dldata.status(),
      dldataResp: this.#dldataResp.status(),
      dldataResult: this.#dldataResult.status(),
      ctrl: Status.Closed,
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
   * Send downlink data `AppDlData` to the broker. The data is sent in the background after
   * checking the message size, and errors such as `PacketTooLarge` are thrown immediately.
   *
   * The trace context of the active context is propagated with message headers.
   *
   * @param {AppDlData} data
   * @throws {Error} Wrong arguments.
   * @throws {GmqError} `PacketTooLarge`.
   */
  sendDlData(data) {
    if (!data || typeof data !== DataTypes.Object || Array.isArray(data)) {
      throw Error('`data` is not an object');
    } else if (!data.correlationId || typeof data.correlationId !== DataTypes.String) {
      throw Error(Errors.ErrParamCorrId);
    }
    for (const name of ['deviceId', 'networkCode', 'networkAddr']) {
      optionalString(data[name], `data.${name}`);
    }
    if (!(data.data instanceof Buffer)) {
      throw Error('`data.data` is not a Buffer');
    }
    validateExtension(data.extension, 'data.extension');
    if (!data.deviceId && (!data.networkCode || !data.networkAddr)) {
      throw Error(Errors.ErrParamAppDev);
    }

    let payload;
    if (this.#opts.format === Format.Protobuf) {
      const dldata = { correlationId: data.correlationId, data: data.data };
      for (const name of ['deviceId', 'networkCode', 'networkAddr']) {
        if (data[name]) {
          dldata[name] = data[name];
        }
      }
      if (data.extension) {
        dldata.extension = jsonToBytes(data.extension);
      }
      payload = Buffer.from(msg.ApplicationDlData.encode(dldata).finish());
    } else {
      payload = Buffer.from(
        JSON.stringify({
          correlationId: data.correlationId,
          deviceId: data.deviceId || undefined,
          networkCode: data.networkCode || undefined,
          networkAddr: data.networkAddr || undefined,
          data: data.data.toString('hex'),
          extension: data.extension || undefined,
        }),
      );
    }
    sendMsg(this.#dldata, this.#opts.format, payload);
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
  #dldataResp;
  /** @type {AmqpQueue|MqttQueue} */
  #dldataResult;
  /** @type {Array<AmqpQueue|MqttQueue>} */
  #queues;
  /** @type {MgrState} */
  #state;
}

/**
 * @param {Buffer} payload
 * @param {Format} format
 * @returns {AppUlData}
 * @throws {Error} Invalid data.
 */
function decodeUlData(payload, format) {
  if (format === Format.Protobuf) {
    const data = msg.ApplicationUlData.decode(payload);
    return {
      dataId: data.dataId,
      time: new Date(toNumber(data.time)),
      pub: new Date(toNumber(data.pub)),
      deviceId: data.deviceId,
      networkId: data.networkId,
      networkCode: data.networkCode,
      networkAddr: data.networkAddr,
      isPublic: data.isPublic,
      data: Buffer.from(data.data),
      extension: Object.hasOwn(data, 'extension') ? bytesToJson(data.extension) : undefined,
    };
  }

  const data = JSON.parse(payload.toString());
  return {
    dataId: requireString(data.dataId, 'dataId'),
    time: parseTime(data.time),
    pub: parseTime(data.pub),
    deviceId: requireString(data.deviceId, 'deviceId'),
    networkId: requireString(data.networkId, 'networkId'),
    networkCode: requireString(data.networkCode, 'networkCode'),
    networkAddr: requireString(data.networkAddr, 'networkAddr'),
    isPublic: !!data.isPublic,
    data: parseHex(data.data),
    extension: validJsonObject(data.extension),
  };
}

/**
 * @param {Buffer} payload
 * @param {Format} format
 * @returns {AppDlDataResp}
 * @throws {Error} Invalid data.
 */
function decodeDlDataResp(payload, format) {
  if (format === Format.Protobuf) {
    const data = msg.ApplicationDlDataResp.decode(payload);
    const result = { correlationId: data.correlationId };
    for (const name of ['dataId', 'error', 'message']) {
      if (Object.hasOwn(data, name)) {
        result[name] = data[name];
      }
    }
    return result;
  }

  const data = JSON.parse(payload.toString());
  const result = { correlationId: requireString(data.correlationId, 'correlationId') };
  for (const name of ['dataId', 'error', 'message']) {
    const value = optionalString(data[name], name);
    if (value !== undefined) {
      result[name] = value;
    }
  }
  return result;
}

/**
 * @param {Buffer} payload
 * @param {Format} format
 * @returns {AppDlDataResult}
 * @throws {Error} Invalid data.
 */
function decodeDlDataResult(payload, format) {
  if (format === Format.Protobuf) {
    const data = msg.DlDataResult.decode(payload);
    const result = { dataId: data.dataId, status: data.status };
    if (Object.hasOwn(data, 'message')) {
      result.message = data.message;
    }
    return result;
  }

  const data = JSON.parse(payload.toString());
  if (!Number.isInteger(data.status)) {
    throw Error('`status` is not an integer');
  }
  const result = { dataId: requireString(data.dataId, 'dataId'), status: data.status };
  const message = optionalString(data.message, 'message');
  if (message !== undefined) {
    result.message = message;
  }
  return result;
}

module.exports = {
  ApplicationMgr,
};
