'use strict';

/**
 * The callback version of `mq/network`.
 *
 * @module sylvia-iot-sdk/mq/callback/network
 */

const network = require('../network');
const { callSend, toCallback, wrapHandler } = require('./wrap');

/**
 * The handler of the callback `NetworkMgr`. Data handlers call the callback with an error to NACK
 * the data.
 *
 * @typedef {Object} NetMgrHandler
 * @property {function(NetworkMgr, MgrStatus)} onStatusChange
 * @property {function(NetworkMgr, Error)} [onError]
 * @property {function(NetworkMgr, NetDlData, function(?Error))} onDlData
 * @property {function(NetworkMgr, NetCtrlMsg, function(?Error))} onCtrl
 */

/**
 * The manager for network queues with callbacks.
 *
 * @class NetworkMgr
 */
class NetworkMgr extends network.NetworkMgr {
  /**
   * @param {Map<string, Connection>} connPool
   * @param {URL|string} hostUri
   * @param {Options} opts
   * @param {NetMgrHandler} handler
   * @throws {Error} Wrong arguments.
   */
  constructor(connPool, hostUri, opts, handler) {
    super(connPool, hostUri, opts, wrapHandler(handler, ['onDlData', 'onCtrl']));
  }

  /**
   * To wait for `Ready`.
   *
   * @param {number} [timeoutMillis] Zero or `undefined` means no timeout.
   * @param {function} [callback]
   *   @param {?Error} callback.err `GmqError` with `ConnectTimeout` or `NotConnected`.
   */
  waitReady(timeoutMillis, callback) {
    toCallback(super.waitReady(timeoutMillis), callback);
  }

  /**
   * To close the manager queues.
   *
   * @param {function} [callback]
   *   @param {?Error} callback.err
   */
  close(callback) {
    toCallback(super.close(), callback);
  }

  /**
   * Send uplink data `NetUlData` to the broker in the background.
   *
   * @param {NetUlData} data
   * @param {function} [callback] Errors are passed to the callback instead of throwing.
   *   @param {?Error} callback.err Wrong arguments or `PacketTooLarge`.
   */
  sendUlData(data, callback) {
    callSend(() => super.sendUlData(data), callback);
  }

  /**
   * Send downlink result data `NetDlDataResult` to the broker in the background.
   *
   * @param {NetDlDataResult} data
   * @param {function} [callback] Errors are passed to the callback instead of throwing.
   *   @param {?Error} callback.err Wrong arguments or `PacketTooLarge`.
   */
  sendDlDataResult(data, callback) {
    callSend(() => super.sendDlDataResult(data), callback);
  }
}

module.exports = {
  NetworkMgr,
};
