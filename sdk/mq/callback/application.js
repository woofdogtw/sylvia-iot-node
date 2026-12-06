'use strict';

/**
 * The callback version of `mq/application`.
 *
 * @module sylvia-iot-sdk/mq/callback/application
 */

const application = require('../application');
const { callSend, toCallback, wrapHandler } = require('./wrap');

/**
 * The handler of the callback `ApplicationMgr`. Data handlers call the callback with an error to
 * NACK the data.
 *
 * @typedef {Object} AppMgrHandler
 * @property {function(ApplicationMgr, MgrStatus)} onStatusChange
 * @property {function(ApplicationMgr, Error)} [onError]
 * @property {function(ApplicationMgr, AppUlData, function(?Error))} onUlData
 * @property {function(ApplicationMgr, AppDlDataResp, function(?Error))} onDlDataResp
 * @property {function(ApplicationMgr, AppDlDataResult, function(?Error))} onDlDataResult
 */

/**
 * The manager for application queues with callbacks.
 *
 * @class ApplicationMgr
 */
class ApplicationMgr extends application.ApplicationMgr {
  /**
   * @param {Map<string, Connection>} connPool
   * @param {URL|string} hostUri
   * @param {Options} opts
   * @param {AppMgrHandler} handler
   * @throws {Error} Wrong arguments.
   */
  constructor(connPool, hostUri, opts, handler) {
    super(
      connPool,
      hostUri,
      opts,
      wrapHandler(handler, ['onUlData', 'onDlDataResp', 'onDlDataResult']),
    );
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
   * Send downlink data `AppDlData` to the broker in the background.
   *
   * @param {AppDlData} data
   * @param {function} [callback] Errors are passed to the callback instead of throwing.
   *   @param {?Error} callback.err Wrong arguments or `PacketTooLarge`.
   */
  sendDlData(data, callback) {
    callSend(() => super.sendDlData(data), callback);
  }
}

module.exports = {
  ApplicationMgr,
};
