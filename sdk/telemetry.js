'use strict';

/**
 * Sets up OpenTelemetry tracing with one call.
 *
 * Other modules of the SDK use the OpenTelemetry API only, so they do nothing without a tracer
 * provider, a context manager and a propagator. Call `init()` to export spans with OTLP over HTTP
 * and propagate the trace context with W3C `traceparent` headers:
 *
 *     const telemetry = require('sylvia-iot-sdk/telemetry');
 *
 *     const shutdown = telemetry.init({
 *       endpoint: 'http://localhost:4318',
 *       serviceName: 'my-adapter',
 *     });
 *     // Before exiting the process.
 *     await shutdown();
 *
 * HTTP request spans (and other spans except message queues) and message queue spans use separate
 * sampling ratios. Child spans follow the sampling decisions of their parents.
 *
 * You can also set up the OpenTelemetry SDK by yourself without this module. The SDK uses the
 * global tracer provider, the global context manager and the global propagator.
 *
 * @module sylvia-iot-sdk/telemetry
 */

const { SpanKind, context, propagation, trace } = require('@opentelemetry/api');
const { AsyncLocalStorageContextManager } = require('@opentelemetry/context-async-hooks');
const { W3CTraceContextPropagator } = require('@opentelemetry/core');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-http');
const { defaultResource, resourceFromAttributes } = require('@opentelemetry/resources');
const {
  BatchSpanProcessor,
  ParentBasedSampler,
  TraceIdRatioBasedSampler,
  TracerProvider,
} = require('@opentelemetry/sdk-trace');

const { DataTypes } = require('general-mq').constants;

const { setMqPropagation } = require('./lib/otel');

/** Default sampling ratio of HTTP request spans. */
const DEF_API_SAMPLE_RATIO = 1.0;
/** Default sampling ratio of message queue spans. */
const DEF_MQ_SAMPLE_RATIO = 0.01;

/**
 * Telemetry configuration.
 *
 * @typedef {Object} Config
 * @property {string} [endpoint] The OTLP HTTP endpoint such as `http://localhost:4318`. Spans are
 *           sent to `[endpoint]/v1/traces`. `init()` does nothing if this is empty.
 * @property {string} [serviceName] The service name of spans. Default is the OpenTelemetry
 *           default `unknown_service:[process name]`.
 * @property {number} [apiSampleRatio=1.0] The sampling ratio (0.0 to 1.0) of HTTP request spans
 *           and other spans except message queues.
 * @property {number} [mqSampleRatio=0.01] The sampling ratio (0.0 to 1.0) of message queue spans
 *           (producer and consumer spans).
 * @property {boolean} [disableMqPropagation=false] Not to propagate the trace context with message
 *           queue headers.
 * @property {Object} [tlsOptions] TLS options (`https.AgentOptions`) of the exporter.
 */

/**
 * The sampler that uses ratios by span kinds. This is used as the root sampler of the parent-based
 * sampler.
 *
 * @private
 */
class KindSampler {
  /**
   * @param {TraceIdRatioBasedSampler} api
   * @param {TraceIdRatioBasedSampler} mq
   */
  constructor(api, mq) {
    this.#api = api;
    this.#mq = mq;
  }

  shouldSample(ctx, traceId, spanName, spanKind, attributes, links) {
    const sampler =
      spanKind === SpanKind.PRODUCER || spanKind === SpanKind.CONSUMER ? this.#mq : this.#api;
    return sampler.shouldSample(ctx, traceId, spanName, spanKind, attributes, links);
  }

  toString() {
    return `KindSampler{api:${this.#api},mq:${this.#mq}}`;
  }

  #api;
  #mq;
}

/**
 * To set up the global tracer provider, the global context manager and the global propagator.
 * Call the returned function to flush and stop exporting spans before exiting the process.
 *
 * This does nothing and returns a no-op function if `endpoint` is empty.
 *
 * @param {Config} [conf]
 * @returns {function(): Promise<void>} The shutdown function.
 * @throws {Error} Wrong arguments.
 */
function init(conf) {
  if (conf === undefined || conf === null) {
    conf = {};
  } else if (typeof conf !== DataTypes.Object || Array.isArray(conf)) {
    throw Error('`conf` is not an object');
  }
  if (!conf.endpoint) {
    return async () => {};
  } else if (typeof conf.endpoint !== DataTypes.String) {
    throw Error('`endpoint` is not a string');
  } else if (conf.serviceName !== undefined && typeof conf.serviceName !== DataTypes.String) {
    throw Error('`serviceName` is not a string');
  } else if (
    conf.disableMqPropagation !== undefined &&
    typeof conf.disableMqPropagation !== DataTypes.Boolean
  ) {
    throw Error('`disableMqPropagation` is not a boolean');
  } else if (
    conf.tlsOptions !== undefined &&
    conf.tlsOptions !== null &&
    (typeof conf.tlsOptions !== DataTypes.Object || Array.isArray(conf.tlsOptions))
  ) {
    throw Error('`tlsOptions` is not an object');
  }
  const apiRatio = ratio(conf.apiSampleRatio, DEF_API_SAMPLE_RATIO, 'apiSampleRatio');
  const mqRatio = ratio(conf.mqSampleRatio, DEF_MQ_SAMPLE_RATIO, 'mqSampleRatio');

  let url = null;
  if (URL.canParse(conf.endpoint)) {
    url = new URL(conf.endpoint);
  }
  if (!url || (url.protocol !== 'http:' && url.protocol !== 'https:') || !url.host) {
    throw Error('`endpoint` must be an HTTP(S) URL');
  }
  const endpoint = `${conf.endpoint.replace(/\/+$/, '')}/v1/traces`;

  const exporterOpts = { url: endpoint };
  if (conf.tlsOptions) {
    exporterOpts.httpAgentOptions = { ...conf.tlsOptions };
  }
  let resource = defaultResource();
  if (conf.serviceName) {
    resource = resource.merge(resourceFromAttributes({ 'service.name': conf.serviceName }));
  }
  const provider = new TracerProvider({
    resource,
    sampler: new ParentBasedSampler({
      root: new KindSampler(
        new TraceIdRatioBasedSampler(apiRatio),
        new TraceIdRatioBasedSampler(mqRatio),
      ),
    }),
    spanProcessors: [new BatchSpanProcessor({ exporter: new OTLPTraceExporter(exporterOpts) })],
  });

  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  trace.setGlobalTracerProvider(provider);
  setMqPropagation(!conf.disableMqPropagation);

  return async () => {
    await provider.shutdown();
  };
}

/**
 * To get the valid ratio or the default value.
 *
 * @param {number} [value]
 * @param {number} def
 * @param {string} name
 * @returns {number}
 * @throws {Error} Wrong arguments.
 */
function ratio(value, def, name) {
  if (value === undefined || value === null) {
    return def;
  } else if (typeof value !== DataTypes.Number || !(value >= 0 && value <= 1)) {
    throw Error(`\`${name}\` must be 0.0 to 1.0`);
  }
  return value;
}

module.exports = {
  DEF_API_SAMPLE_RATIO,
  DEF_MQ_SAMPLE_RATIO,
  init,
};
