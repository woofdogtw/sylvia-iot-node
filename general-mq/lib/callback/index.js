'use strict';

/**
 * Callback APIs that wrap the `async`/`await` APIs. The classes are the same as the `async` ones
 * except that the following functions take the callback as the last argument instead of returning
 * `Promise`:
 *
 * - `connectAsync(timeoutMillis, callback)`
 * - `close(callback)`
 * - `sendMsg(payload, [props], callback)`
 * - `ack(msg, callback)`
 * - `nack(msg, callback)`
 *
 * @module general-mq/lib/callback
 */

const { AmqpConnection: AsyncAmqpConnection } = require('../amqp-connection');
const { AmqpQueue: AsyncAmqpQueue } = require('../amqp-queue');
const { MqttConnection: AsyncMqttConnection } = require('../mqtt-connection');
const { MqttQueue: AsyncMqttQueue } = require('../mqtt-queue');

/**
 * To call the callback with the result of the promise.
 *
 * @private
 * @param {Promise} promise
 * @param {function} [callback]
 *   @param {?Error} callback.err
 */
function toCallback(promise, callback) {
  promise.then(
    () => {
      if (callback) {
        callback(null);
      }
    },
    (err) => {
      if (callback) {
        callback(err);
      }
    },
  );
}

/**
 * To call the function and pass the result or the thrown error to the callback.
 *
 * @private
 * @param {function} fn The function that returns a promise.
 * @param {function} [callback]
 */
function callAsync(fn, callback) {
  let promise;
  try {
    promise = fn();
  } catch (err) {
    promise = Promise.reject(err);
  }
  toCallback(promise, callback);
}

/**
 * To make the callback versions of common functions of connections.
 *
 * @param {function} Base The `async` connection class.
 * @returns {function}
 */
function connectionClass(Base) {
  return class extends Base {
    /**
     * @param {number} timeoutMillis
     * @param {function} [callback]
     *   @param {?Error} callback.err
     */
    connectAsync(timeoutMillis, callback) {
      callAsync(() => super.connectAsync(timeoutMillis), callback);
    }

    /**
     * @param {function} [callback]
     *   @param {?Error} callback.err
     */
    close(callback) {
      callAsync(() => super.close(), callback);
    }
  };
}

/**
 * To make the callback versions of common functions of queues.
 *
 * @param {function} Base The `async` queue class.
 * @returns {function}
 */
function queueClass(Base) {
  return class extends Base {
    /**
     * @param {number} timeoutMillis
     * @param {function} [callback]
     *   @param {?Error} callback.err
     */
    connectAsync(timeoutMillis, callback) {
      callAsync(() => super.connectAsync(timeoutMillis), callback);
    }

    /**
     * @param {function} [callback]
     *   @param {?Error} callback.err
     */
    close(callback) {
      callAsync(() => super.close(), callback);
    }

    /**
     * @param {Buffer} payload
     * @param {MsgProps|function} [props]
     * @param {function} [callback]
     *   @param {?Error} callback.err
     */
    sendMsg(payload, props, callback) {
      if (typeof props === 'function') {
        callback = props;
        props = undefined;
      }
      callAsync(() => super.sendMsg(payload, props), callback);
    }

    /**
     * @param {AmqpMessage|MqttMessage} msg
     * @param {function} [callback]
     *   @param {?Error} callback.err
     */
    ack(msg, callback) {
      callAsync(() => super.ack(msg), callback);
    }

    /**
     * @param {AmqpMessage|MqttMessage} msg
     * @param {function} [callback]
     *   @param {?Error} callback.err
     */
    nack(msg, callback) {
      callAsync(() => super.nack(msg), callback);
    }
  };
}

/** @class AmqpConnection */
const AmqpConnection = connectionClass(AsyncAmqpConnection);
/** @class AmqpQueue */
const AmqpQueue = queueClass(AsyncAmqpQueue);
/** @class MqttConnection */
const MqttConnection = connectionClass(AsyncMqttConnection);
/** @class MqttQueue */
const MqttQueue = queueClass(AsyncMqttQueue);

/**
 * @typedef {Object} Engine
 * @property {AmqpConnection|MqttConnection} Connection
 * @property {AmqpQueue|MqttQueue} Queue
 */

module.exports = {
  /** @type {Engine} */
  amqp: {
    Connection: AmqpConnection,
    Queue: AmqpQueue,
  },
  /** @type {Engine} */
  mqtt: {
    Connection: MqttConnection,
    Queue: MqttQueue,
  },
  AmqpConnection,
  AmqpQueue,
  MqttConnection,
  MqttQueue,
};
