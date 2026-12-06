'use strict';

const assert = require('assert');

const { SpanKind, SpanStatusCode, propagation, trace } = require('@opentelemetry/api');
const { W3CTraceContextPropagator } = require('@opentelemetry/core');

const { mqHeaders, setMqPropagation, withMqSpan } = require('../lib/otel');
const telemetry = require('../telemetry');
const lib = require('./lib');

/** The mock OTLP server for tests that export spans. */
let collector = null;

/**
 * Test `init()` without the endpoint.
 */
async function testNoop() {
  for (const conf of [undefined, null, {}, { endpoint: '' }]) {
    const shutdown = telemetry.init(conf);
    assert.strictEqual(typeof shutdown, 'function');
    await shutdown();
  }
  // No spans are recorded.
  const span = trace.getTracer('test').startSpan('span');
  assert.strictEqual(span.isRecording(), false);
  span.end();
}

/**
 * Test `init()` with wrong configurations.
 */
function testWrongConf() {
  const endpoint = 'http://localhost:4318';
  for (const conf of [
    1,
    [],
    { endpoint: 1 },
    { endpoint: 'localhost:4318' },
    { endpoint: 'ftp://localhost' },
    { endpoint: 'http://' },
    { endpoint, serviceName: 1 },
    { endpoint, apiSampleRatio: -0.1 },
    { endpoint, apiSampleRatio: 1.1 },
    { endpoint, apiSampleRatio: '1' },
    { endpoint, mqSampleRatio: NaN },
    { endpoint, disableMqPropagation: 1 },
    { endpoint, tlsOptions: [] },
  ]) {
    assert.throws(() => telemetry.init(conf), JSON.stringify(conf));
  }
  assert.strictEqual(telemetry.DEF_API_SAMPLE_RATIO, 1.0);
  assert.strictEqual(telemetry.DEF_MQ_SAMPLE_RATIO, 0.01);
}

/**
 * Test `init()` and exporting spans to a mock OTLP server.
 */
async function testExport() {
  const requests = [];
  const server = await lib.startServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      requests.push({ url: req.url, body: Buffer.concat(chunks).toString() });
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{}');
    });
  });
  try {
    const shutdown = telemetry.init({
      endpoint: `${server.url}/`,
      serviceName: 'sdk-test',
      tlsOptions: { keepAlive: false },
    });
    const tracer = trace.getTracer('test');
    tracer.startActiveSpan('api-span', (span) => {
      assert.ok(span.isRecording());
      // MQ headers carry the trace context of the active span.
      const headers = mqHeaders();
      assert.strictEqual(headers.length, 1);
      assert.strictEqual(headers[0][0], 'traceparent');
      assert.strictEqual(lib.traceIdOf(headers[0][1]), span.spanContext().traceId);
      span.end();
    });
    await shutdown();
    assert.ok(requests.length > 0, 'no exported spans');
    assert.strictEqual(requests[0].url, '/v1/traces');
    assert.ok(requests[0].body.includes('api-span'));
    assert.ok(requests[0].body.includes('sdk-test'));
  } finally {
    await server.close();
  }
}

/**
 * Test sampling ratios by span kinds and the parent-based sampling.
 */
async function testSampler() {
  let shutdown = telemetry.init({
    endpoint: collector.url,
    apiSampleRatio: 0,
    mqSampleRatio: 1,
  });
  let tracer = trace.getTracer('test');
  const kinds = [SpanKind.INTERNAL, SpanKind.SERVER, SpanKind.CLIENT];
  for (const kind of kinds) {
    const span = tracer.startSpan('span', { kind });
    assert.strictEqual(span.isRecording(), false, `kind ${kind}`);
    span.end();
  }
  for (const kind of [SpanKind.PRODUCER, SpanKind.CONSUMER]) {
    const span = tracer.startSpan('span', { kind });
    assert.strictEqual(span.isRecording(), true, `kind ${kind}`);
    span.end();
  }
  // Child spans follow the parent.
  tracer.startActiveSpan('parent', { kind: SpanKind.CONSUMER }, (parent) => {
    const child = tracer.startSpan('child');
    assert.strictEqual(child.isRecording(), true);
    child.end();
    parent.end();
  });
  await shutdown();
  lib.resetTracing();

  shutdown = telemetry.init({
    endpoint: collector.url,
    apiSampleRatio: 1,
    mqSampleRatio: 0,
  });
  // Tracers of the previous provider are not changed after resetting.
  tracer = trace.getTracer('test');
  tracer.startActiveSpan('parent', { kind: SpanKind.SERVER }, (parent) => {
    assert.strictEqual(parent.isRecording(), true);
    const child = tracer.startSpan('child', { kind: SpanKind.PRODUCER });
    assert.strictEqual(child.isRecording(), true);
    child.end();
    parent.end();
  });
  const span = tracer.startSpan('span', { kind: SpanKind.CONSUMER });
  assert.strictEqual(span.isRecording(), false);
  span.end();
  await shutdown();
}

/**
 * Test `disableMqPropagation`.
 */
async function testDisableMqPropagation() {
  const shutdown = telemetry.init({
    endpoint: collector.url,
    disableMqPropagation: true,
  });
  trace.getTracer('test').startActiveSpan('span', (span) => {
    assert.ok(span.isRecording());
    assert.deepStrictEqual(mqHeaders(), []);
    span.end();
  });
  await shutdown();
}

/**
 * Test consumer spans of `withMqSpan()`: the parent from headers, the attribute and the error
 * status of the rejected function.
 */
async function testMqSpan() {
  const { provider, exporter } = lib.setupTracing();
  const parent = provider.getTracer('test').startSpan('producer');
  const parentContext = parent.spanContext();
  parent.end();
  const headers = [['TraceParent', `00-${parentContext.traceId}-${parentContext.spanId}-01`]];

  // The resolved value is returned and the span is OK.
  const value = await withMqSpan('queue.ok', headers, async () => {
    assert.strictEqual(trace.getActiveSpan().spanContext().traceId, parentContext.traceId);
    return 'value';
  });
  assert.strictEqual(value, 'value');

  // The rejected error is thrown and the span is ERROR.
  await assert.rejects(
    withMqSpan('queue.err', [], async () => {
      throw Error('handler error');
    }),
    /handler error/,
  );

  const spans = exporter.getFinishedSpans();
  const ok = spans.find((s) => s.name === 'queue.ok');
  assert.ok(ok, 'no queue.ok span');
  assert.strictEqual(ok.kind, SpanKind.CONSUMER);
  assert.strictEqual(ok.parentSpanContext.spanId, parentContext.spanId);
  assert.strictEqual(ok.attributes['messaging.destination.name'], 'queue.ok');
  assert.strictEqual(ok.status.code, SpanStatusCode.UNSET);
  const err = spans.find((s) => s.name === 'queue.err');
  assert.ok(err, 'no queue.err span');
  assert.strictEqual(err.parentSpanContext, undefined);
  assert.strictEqual(err.status.code, SpanStatusCode.ERROR);
  assert.match(err.status.message, /handler error/);
}

/**
 * Test the header getter with propagators that use `keys()`.
 */
async function testMqGetterKeys() {
  lib.setupTracing();
  const w3c = new W3CTraceContextPropagator();
  let keys = null;
  // The global propagator can be set only once until disabled.
  propagation.disable();
  propagation.setGlobalPropagator({
    inject: (ctx, carrier, setter) => w3c.inject(ctx, carrier, setter),
    extract: (ctx, carrier, getter) => {
      keys = getter.keys(carrier);
      return w3c.extract(ctx, carrier, getter);
    },
    fields: () => w3c.fields(),
  });
  await withMqSpan(
    'queue',
    [
      ['traceparent', `00-${'1'.repeat(32)}-${'2'.repeat(16)}-01`],
      ['k', 'v'],
    ],
    async () => {
      assert.strictEqual(trace.getActiveSpan().spanContext().traceId, '1'.repeat(32));
    },
  );
  assert.deepStrictEqual(keys, ['traceparent', 'k']);
}

function suite() {
  return function () {
    before(async function () {
      collector = await lib.startServer((req, res) => {
        req.resume();
        req.on('end', () => {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end('{}');
        });
      });
    });
    after(async function () {
      await collector.close();
    });

    it('init() without endpoint', testNoop);
    it('init() with wrong configurations', testWrongConf);
    it('init() and export spans', testExport);
    it('init() with sampling ratios', testSampler);
    it('init() with disableMqPropagation', testDisableMqPropagation);
    it('consumer spans of message queues', testMqSpan);
    it('message queue header getter keys()', testMqGetterKeys);

    afterEach(function () {
      lib.resetTracing();
      setMqPropagation(true);
    });
  };
}

module.exports = {
  suite,
};
