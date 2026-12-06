'use strict';

const { DataTypes } = require('general-mq').constants;

/**
 * To convert callback data handlers `fn(mgr, data, callback)` to `async` handlers.
 *
 * @private
 * @param {Object} handler
 * @param {string[]} names Names of data handlers.
 * @returns {Object}
 */
function wrapHandler(handler, names) {
  if (!handler || typeof handler !== DataTypes.Object || Array.isArray(handler)) {
    return handler;
  }
  const wrapped = { ...handler };
  for (const name of names) {
    const fn = handler[name];
    if (typeof fn !== DataTypes.Function) {
      continue;
    }
    wrapped[name] = (mgr, data) =>
      new Promise((resolve, reject) => {
        fn.call(handler, mgr, data, (err) => (err ? reject(err) : resolve()));
      });
  }
  for (const name of ['onStatusChange', 'onError']) {
    if (typeof handler[name] === DataTypes.Function) {
      wrapped[name] = handler[name].bind(handler);
    }
  }
  return wrapped;
}

/**
 * To call the callback with the result of the promise.
 *
 * @private
 * @param {Promise} promise
 * @param {function} [callback]
 */
function toCallback(promise, callback) {
  promise.then(
    () => callback && callback(null),
    (err) => callback && callback(err),
  );
}

/**
 * To call the sending function and pass the error to the callback (if any) instead of throwing.
 *
 * @private
 * @param {function} fn
 * @param {function} [callback]
 */
function callSend(fn, callback) {
  if (callback === undefined) {
    return void fn();
  } else if (typeof callback !== DataTypes.Function) {
    throw Error('`callback` is not a function');
  }
  try {
    fn();
  } catch (err) {
    return void process.nextTick(() => callback(err));
  }
  process.nextTick(() => callback(null));
}

module.exports = {
  callSend,
  toCallback,
  wrapHandler,
};
