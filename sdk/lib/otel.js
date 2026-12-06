'use strict';

/**
 * OpenTelemetry utilities with the OpenTelemetry API only. Without a tracer provider, a context
 * manager and a propagator (such as `telemetry.init()`), all functions do nothing.
 *
 * @private
 * @module sylvia-iot-sdk/lib/otel
 */

const {
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  context,
  isSpanContextValid,
  propagation,
  trace,
} = require('@opentelemetry/api');

/** The instrumentation scope name of message queue spans. */
const MQ_TRACER_NAME = 'sylvia-iot-sdk/mq';

/** The getter of message headers (`Array<[name, value]>`). */
const mqGetter = {
  get(carrier, key) {
    const k = key.toLowerCase();
    for (const [name, value] of carrier) {
      if (name.toLowerCase() === k) {
        return value;
      }
    }
    return undefined;
  },
  keys(carrier) {
    return carrier.map(([name]) => name);
  },
};

/** The setter of message headers (`Array<[name, value]>`). */
const mqSetter = {
  set(carrier, key, value) {
    carrier.push([key, value]);
  },
};

/** To disable the trace context propagation of message queues. */
let mqPropagationDisabled = false;

/**
 * To enable or disable the trace context propagation of message queues. Default is enabled.
 *
 * @param {boolean} enabled
 */
function setMqPropagation(enabled) {
  mqPropagationDisabled = !enabled;
}

/**
 * Is there a valid span in the active context.
 *
 * @returns {boolean}
 */
function hasActiveSpan() {
  const spanContext = trace.getSpanContext(context.active());
  return !!spanContext && isSpanContextValid(spanContext);
}

/**
 * To get the headers that carry the trace context of the active context for message queues.
 *
 * @returns {Array<Array<string>>}
 */
function mqHeaders() {
  if (mqPropagationDisabled || !hasActiveSpan()) {
    return [];
  }
  const headers = [];
  propagation.inject(context.active(), headers, mqSetter);
  return headers;
}

/**
 * To run the function in the consumer span of a received message that continues the trace of the
 * sender. The span ends after the function completes.
 *
 * @param {string} queue The queue name.
 * @param {Array<Array<string>>} headers The message headers.
 * @param {function(): Promise} fn
 * @returns {Promise}
 */
function withMqSpan(queue, headers, fn) {
  let parent = ROOT_CONTEXT;
  if (headers.length > 0) {
    parent = propagation.extract(ROOT_CONTEXT, headers, mqGetter);
  }
  const opts = {
    kind: SpanKind.CONSUMER,
    attributes: { 'messaging.destination.name': queue },
  };
  return trace.getTracer(MQ_TRACER_NAME).startActiveSpan(queue, opts, parent, async (span) => {
    try {
      return await fn();
    } catch (err) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: `${err}` });
      throw err;
    } finally {
      span.end();
    }
  });
}

/**
 * To inject the trace context of the active context into HTTP request headers.
 *
 * @param {Object} headers The header name/value pairs.
 */
function injectHttp(headers) {
  if (!hasActiveSpan()) {
    return;
  }
  propagation.inject(context.active(), headers);
}

module.exports = {
  injectHttp,
  mqHeaders,
  setMqPropagation,
  withMqSpan,
};
