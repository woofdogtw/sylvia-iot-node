'use strict';

const assert = require('assert');

const { SpanKind } = require('@opentelemetry/api');

const { GmqError } = require('general-mq');
const { Errors: GmqErrors, Status } = require('general-mq').constants;

const { ContentType, Format, MgrStatus } = require('../../mq/constants');
const {
  sylvia_iot: {
    sdk: { v1: msg },
  },
} = require('../../mq/msg/sylvia-iot-sdk');
const lib = require('../lib');
const mqLib = require('./lib');

const { state } = mqLib;

const QUEUE_PREFIX = 'broker.application.unit_code.code_application.';
const DATA_FNS = ['onUlData', 'onDlDataResp', 'onDlDataResult'];

/**
 * The test handler that NACKs the first data of each kind.
 */
class AppTestHandler {
  constructor() {
    this.statusChanged = false;
    this.statuses = [];
    this.errors = [];
    this.ulData = [];
    this.dlDataResp = [];
    this.dlDataResult = [];
    this.traceIds = [];
    this.nacked = { ul: false, resp: false, result: false };
  }

  onStatusChange(_mgr, status) {
    this.statusChanged = true;
    this.statuses.push(status);
  }

  onError(_mgr, err) {
    this.errors.push(err);
  }

  async onUlData(_mgr, data) {
    if (!this.nacked.ul) {
      this.nacked.ul = true;
      throw Error('test NACK');
    }
    this.ulData.push(data);
    this.traceIds.push(mqLib.activeTraceId());
  }

  async onDlDataResp(_mgr, data) {
    if (!this.nacked.resp) {
      this.nacked.resp = true;
      throw Error('test NACK');
    }
    this.dlDataResp.push(data);
  }

  async onDlDataResult(_mgr, data) {
    if (!this.nacked.result) {
      this.nacked.result = true;
      throw Error('test NACK');
    }
    this.dlDataResult.push(data);
  }

  /** @returns {Object} The handler of the variant. */
  variant() {
    return mqLib.toVariantHandler(this, DATA_FNS);
  }
}

/** @returns {Options} The default options for tests. */
function appOpts() {
  return {
    unitId: 'unit_id',
    unitCode: 'unit_code',
    id: 'id_application',
    name: 'code_application',
    sharedPrefix: mqLib.SHARED_PREFIX,
  };
}

/**
 * @param {Options} [opts]
 * @param {AppTestHandler} [handler]
 * @returns {Promise<ApplicationMgr>}
 */
function newAppMgr(opts, handler) {
  return mqLib.newMgr(
    state.variant.ApplicationMgr,
    opts || appOpts(),
    (handler || new AppTestHandler()).variant(),
  );
}

/**
 * Test new managers with default options.
 */
async function newDefault() {
  const handler = new AppTestHandler();
  const mgr = new state.variant.ApplicationMgr(
    state.connPool,
    mqLib.hostUri(),
    appOpts(),
    handler.variant(),
  );
  state.mgrs.push(mgr);
  assert.strictEqual(mgr.unitId(), 'unit_id');
  assert.strictEqual(mgr.unitCode(), 'unit_code');
  assert.strictEqual(mgr.id(), 'id_application');
  assert.strictEqual(mgr.name(), 'code_application');
  assert.ok(await lib.waitFor(() => handler.statusChanged), 'status not changed');
  assert.strictEqual(mgr.status(), MgrStatus.Ready);
  assert.deepStrictEqual(handler.statuses, [MgrStatus.Ready]);
  assert.deepStrictEqual(mgr.mqStatus(), {
    uldata: Status.Connected,
    dldata: Status.Connected,
    dldataResp: Status.Connected,
    dldataResult: Status.Connected,
    ctrl: Status.Closed,
  });

  // The host URI can be a string and the connection is shared.
  const opts = { ...appOpts(), name: 'code_application2' };
  const mgr2 = new state.variant.ApplicationMgr(
    state.connPool,
    `${state.engine}://localhost`,
    opts,
    handler.variant(),
  );
  state.mgrs.push(mgr2);
  await mqLib.waitReady(mgr2, lib.WAIT_TIMEOUT);
  assert.strictEqual(state.connPool.size, 1);
  assert.strictEqual([...state.connPool.values()][0].count, 8);
}

/**
 * Test new managers with manual options.
 */
async function newManual() {
  const handler = new AppTestHandler();
  const opts = { ...appOpts(), prefetch: 1, persistent: true, format: Format.Protobuf };
  const mgr = await newAppMgr(opts, handler);

  // Managers with different prefetch values use different MQTT connections.
  const opts2 = { ...appOpts(), name: 'code_application2', prefetch: 2, persistent: false };
  const mgr2 = await newAppMgr(opts2, handler);
  assert.strictEqual(state.connPool.size, state.engine === 'mqtt' ? 2 : 1);
  await mqLib.closeMgr(mgr2);
  state.mgrs.splice(state.mgrs.indexOf(mgr2), 1);
  assert.strictEqual(state.connPool.size, 1);
  assert.strictEqual(mgr.status(), MgrStatus.Ready);
}

/**
 * Test new managers with wrong options.
 */
async function newWrongOpts() {
  const { ApplicationMgr } = state.variant;
  const handler = new AppTestHandler().variant();
  const uri = mqLib.hostUri();
  const pool = new Map();

  assert.throws(() => new ApplicationMgr(null, uri, appOpts(), handler));
  assert.throws(() => new ApplicationMgr(pool, null, appOpts(), handler));
  assert.throws(() => new ApplicationMgr(pool, ':://', appOpts(), handler));
  assert.throws(() => new ApplicationMgr(pool, uri, null, handler));
  assert.throws(() => new ApplicationMgr(pool, uri, appOpts(), null));
  for (const name of ['onStatusChange', ...DATA_FNS]) {
    assert.throws(() => new ApplicationMgr(pool, uri, appOpts(), { ...handler, [name]: 1 }), name);
  }
  assert.throws(() => new ApplicationMgr(pool, uri, appOpts(), { ...handler, onError: 1 }));
  for (const opts of [
    {},
    { unitCode: 'unit_code' },
    { unitId: 'unit_id' },
    { unitId: 'unit_id', unitCode: 'unit_code' },
    { unitId: 'unit_id', unitCode: 'unit_code', id: 'id_application' },
    { ...appOpts(), unitId: '' },
    { ...appOpts(), unitId: 1 },
    { ...appOpts(), unitCode: 1 },
    { ...appOpts(), prefetch: 65536 },
    { ...appOpts(), prefetch: 1.5 },
    { ...appOpts(), persistent: 1 },
    { ...appOpts(), sharedPrefix: 1 },
    { ...appOpts(), format: 'xml' },
    { ...appOpts(), tlsOptions: [] },
  ]) {
    assert.throws(() => new ApplicationMgr(pool, uri, opts, handler), JSON.stringify(opts));
  }
  assert.throws(() => new ApplicationMgr(pool, 'http://localhost', appOpts(), handler));
  assert.strictEqual(pool.size, 0);
}

/**
 * Test `close()`.
 */
async function close() {
  const handler = new AppTestHandler();
  const mgr = await newAppMgr(appOpts(), handler);
  const statusCount = handler.statuses.length;
  await mqLib.closeMgr(mgr);
  state.mgrs.splice(state.mgrs.indexOf(mgr), 1);
  assert.strictEqual(state.connPool.size, 0);
  // No notifications after closing.
  await lib.sleep(100);
  assert.strictEqual(handler.statuses.length, statusCount);
}

/**
 * Test `waitReady()`.
 */
async function waitReady() {
  const handler = new AppTestHandler();
  const mgr = await newAppMgr(appOpts(), handler);
  await mqLib.waitReady(mgr);
  await mqLib.waitReady(mgr, 0);
  await assert.rejects(mqLib.waitReady(mgr, -1));

  // Not connected brokers.
  const mgr2 = new state.variant.ApplicationMgr(
    state.connPool,
    mqLib.hostUri('localhost:1'),
    appOpts(),
    handler.variant(),
  );
  state.mgrs.push(mgr2);
  assert.strictEqual(mgr2.status(), MgrStatus.NotReady);
  await assert.rejects(
    mqLib.waitReady(mgr2, 100),
    (err) => err instanceof GmqError && err.code === GmqErrors.ConnectTimeout,
  );
  // Closing rejects waiting.
  const wait = mqLib.waitReady(mgr2);
  await mqLib.closeMgr(mgr2);
  state.mgrs.splice(state.mgrs.indexOf(mgr2), 1);
  await assert.rejects(wait, (err) => err.code === GmqErrors.NotConnected);
  await assert.rejects(mqLib.waitReady(mgr2), (err) => err.code === GmqErrors.NotConnected);
}

/**
 * Test `onError()` with a queue declaration error of RabbitMQ.
 */
async function onError() {
  if (state.engine !== 'amqp') {
    return;
  }
  // Create a queue with different arguments to make the declaration of the manager fail.
  await lib.putRabbitmqQueue(`${QUEUE_PREFIX}uldata`, {
    durable: true,
    arguments: { 'x-max-length': 10 },
  });
  const handler = new AppTestHandler();
  const mgr = await mqLib.newMgr(state.variant.ApplicationMgr, appOpts(), handler.variant(), false);
  assert.ok(await lib.waitFor(() => handler.errors.length > 0), 'no errors');
  assert.strictEqual(mgr.status(), MgrStatus.NotReady);
}

/**
 * Test receiving uldata.
 *
 * @param {Format} format
 */
function uldata(format) {
  return async function () {
    const handler = new AppTestHandler();
    const mgr = await newAppMgr(appOpts(), handler);
    const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}uldata`, false);

    const now = Date.now();
    const datas = [
      { dataId: '1', time: now, pub: now + 1, isPublic: true, data: Buffer.from([1]) },
      {
        dataId: '2',
        time: now + 1,
        pub: now + 2,
        isPublic: false,
        data: Buffer.from([2]),
        extension: { key: 'value' },
      },
      { dataId: '3', time: now + 2, pub: now + 3, isPublic: true, data: Buffer.alloc(0) },
    ];
    for (const d of datas) {
      const common = {
        dataId: d.dataId,
        deviceId: `device_id${d.dataId}`,
        networkId: `network_id${d.dataId}`,
        networkCode: `network_code${d.dataId}`,
        networkAddr: `network_addr${d.dataId}`,
        isPublic: d.isPublic,
        profile: 'profile',
      };
      if (format === Format.Protobuf) {
        const payload = msg.ApplicationUlData.encode({
          ...common,
          time: d.time,
          pub: d.pub,
          data: d.data,
          extension: d.extension ? Buffer.from(JSON.stringify(d.extension)) : undefined,
        }).finish();
        await mqLib.brokerSend(queue, Buffer.from(payload), ContentType.Protobuf);
      } else {
        await mqLib.brokerSend(queue, {
          ...common,
          time: new Date(d.time).toISOString(),
          pub: new Date(d.pub).toISOString(),
          data: d.data.toString('hex'),
          extension: d.extension,
        });
      }
    }

    const expectCount = mqLib.expectCountAfterNack(datas.length);
    assert.ok(
      await lib.waitFor(() => handler.ulData.length >= expectCount),
      `received ${handler.ulData.length}/${expectCount}`,
    );
    for (const data of handler.ulData) {
      const idx = datas.findIndex((d) => d.dataId === data.dataId);
      assert.notStrictEqual(idx, -1, `receive wrong data ${data.dataId}`);
      if (idx === 0) {
        assert.strictEqual(state.engine, 'amqp');
      }
      const d = datas[idx];
      assert.deepStrictEqual(data, {
        dataId: d.dataId,
        time: new Date(d.time),
        pub: new Date(d.pub),
        deviceId: `device_id${d.dataId}`,
        networkId: `network_id${d.dataId}`,
        networkCode: `network_code${d.dataId}`,
        networkAddr: `network_addr${d.dataId}`,
        isPublic: d.isPublic,
        data: d.data,
        extension: d.extension,
      });
    }
    assert.strictEqual(mgr.status(), MgrStatus.Ready);
  };
}

/**
 * Test receiving uldata with wrong content.
 */
async function uldataWrong() {
  const handler = new AppTestHandler();
  handler.nacked.ul = true;
  await newAppMgr(appOpts(), handler);
  const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}uldata`, false);

  const now = new Date().toISOString();
  const valid = {
    dataId: '1',
    time: now,
    pub: now,
    deviceId: 'device_id1',
    networkId: 'network_id1',
    networkCode: 'network_code1',
    networkAddr: 'network_addr1',
    isPublic: true,
    data: '01',
  };
  await mqLib.brokerSend(queue, Buffer.from('{'));
  await mqLib.brokerSend(queue, { ...valid, time: '2022-20-29T11:45:00.000Z' });
  await mqLib.brokerSend(queue, { ...valid, pub: '2022-20-29T11:45:00.000Z' }, ContentType.Json);
  await mqLib.brokerSend(queue, { ...valid, data: 'gg' });
  await mqLib.brokerSend(queue, { ...valid, data: '0' });
  await mqLib.brokerSend(queue, { ...valid, deviceId: 1 });
  await mqLib.brokerSend(queue, { ...valid, extension: [] });
  await mqLib.brokerSend(queue, valid, 'text/plain');
  await mqLib.brokerSend(queue, Buffer.from([0xff, 0xff]), ContentType.Protobuf);
  for (const extension of ['[]', '{', '']) {
    const payload = msg.ApplicationUlData.encode({
      dataId: '1',
      extension: Buffer.from(extension),
    }).finish();
    await mqLib.brokerSend(queue, Buffer.from(payload), 'application/protobuf');
  }
  // The valid one is received.
  await mqLib.brokerSend(queue, { ...valid, dataId: 'valid' });

  assert.ok(await lib.waitFor(() => handler.ulData.length > 0), 'cannot receive valid data');
  await lib.sleep(200);
  assert.deepStrictEqual(
    handler.ulData.map((d) => d.dataId),
    ['valid'],
  );
}

/**
 * Test generating dldata.
 *
 * @param {Format} format
 */
function dldata(format) {
  return async function () {
    const handler = new AppTestHandler();
    const mgr = await newAppMgr({ ...appOpts(), format }, handler);
    const recorder = new mqLib.BrokerRecorder();
    await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata`, true, recorder);

    const data1 = {
      correlationId: '1',
      deviceId: 'device1',
      data: Buffer.from([1]),
      extension: { key: 'value' },
    };
    await mqLib.sendOk(mgr, 'sendDlData', data1);
    const data2 = {
      correlationId: '2',
      networkCode: 'code',
      networkAddr: 'addr2',
      data: Buffer.from([2]),
    };
    await mqLib.sendOk(mgr, 'sendDlData', data2);

    assert.ok(await lib.waitFor(() => recorder.messages.length >= 2), 'cannot receive dldata');
    for (const m of recorder.messages) {
      let data;
      if (format === Format.Protobuf) {
        assert.strictEqual(m.contentType, ContentType.Protobuf);
        const d = msg.ApplicationDlData.decode(m.payload);
        data = { correlationId: d.correlationId, data: Buffer.from(d.data) };
        for (const name of ['deviceId', 'networkCode', 'networkAddr']) {
          if (Object.hasOwn(d, name)) {
            data[name] = d[name];
          }
        }
        if (Object.hasOwn(d, 'extension')) {
          data.extension = JSON.parse(Buffer.from(d.extension).toString());
        }
      } else {
        assert.strictEqual(m.contentType, null);
        data = JSON.parse(m.payload.toString());
        data.data = Buffer.from(data.data, 'hex');
      }
      if (data.correlationId === '1') {
        assert.deepStrictEqual(data, data1);
      } else {
        assert.deepStrictEqual(data, data2);
      }
    }
  };
}

/**
 * Test sending dldata with wrong content.
 */
async function dldataWrong() {
  const mgr = await newAppMgr();
  const data = { correlationId: '1', deviceId: 'device', data: Buffer.from([0]) };
  for (const wrong of [
    null,
    [],
    { ...data, correlationId: '' },
    { ...data, deviceId: '' },
    { ...data, deviceId: '', networkCode: 'code' },
    { ...data, deviceId: '', networkAddr: 'addr' },
    { ...data, deviceId: 1 },
    { ...data, networkCode: 1 },
    { ...data, data: 'data' },
    { ...data, extension: [] },
  ]) {
    const err = await mqLib.send(mgr, 'sendDlData', wrong);
    assert.ok(err instanceof Error, JSON.stringify(wrong));
  }
  // MQTT checks the packet size before sending.
  if (state.engine === 'mqtt') {
    const err = await mqLib.send(mgr, 'sendDlData', { ...data, data: Buffer.alloc(1024 * 1024) });
    assert.ok(err instanceof GmqError && err.code === GmqErrors.PacketTooLarge, `${err}`);
  }
  if (state.variant.callback) {
    assert.throws(() => mgr.sendDlData(data, 1));
  }
}

/**
 * Test receiving dldata-resp.
 *
 * @param {Format} format
 */
function dldataResp(format) {
  return async function () {
    const handler = new AppTestHandler();
    await newAppMgr(appOpts(), handler);
    const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata-resp`, false);

    const datas = [
      { correlationId: '1', dataId: 'data_id1' },
      { correlationId: '2', dataId: 'data_id2' },
      { correlationId: '3', error: 'error3', message: 'message3' },
    ];
    for (const d of datas) {
      if (format === Format.Protobuf) {
        const payload = msg.ApplicationDlDataResp.encode(d).finish();
        await mqLib.brokerSend(queue, Buffer.from(payload), ContentType.Protobuf);
      } else {
        await mqLib.brokerSend(queue, d, ContentType.Json);
      }
    }

    const expectCount = mqLib.expectCountAfterNack(datas.length);
    assert.ok(await lib.waitFor(() => handler.dlDataResp.length >= expectCount));
    for (const data of handler.dlDataResp) {
      const d = datas.find((d) => d.correlationId === data.correlationId);
      assert.deepStrictEqual(data, d);
    }
  };
}

/**
 * Test receiving dldata-resp with wrong content.
 */
async function dldataRespWrong() {
  const handler = new AppTestHandler();
  handler.nacked.resp = true;
  await newAppMgr(appOpts(), handler);
  const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata-resp`, false);

  await mqLib.brokerSend(queue, Buffer.from('{'));
  await mqLib.brokerSend(queue, { correlationId: 1 });
  await mqLib.brokerSend(queue, { correlationId: '1', dataId: 1 });
  await mqLib.brokerSend(queue, { correlationId: '1' }, 'text/plain');
  await mqLib.brokerSend(queue, Buffer.from([0xff, 0xff]), ContentType.Protobuf);
  await mqLib.brokerSend(queue, { correlationId: 'valid' });

  assert.ok(await lib.waitFor(() => handler.dlDataResp.length > 0), 'cannot receive valid data');
  await lib.sleep(200);
  assert.deepStrictEqual(handler.dlDataResp, [{ correlationId: 'valid' }]);
}

/**
 * Test receiving dldata-result.
 *
 * @param {Format} format
 */
function dldataResult(format) {
  return async function () {
    const handler = new AppTestHandler();
    await newAppMgr(appOpts(), handler);
    const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata-result`, false);

    const datas = [
      { dataId: '1', status: -1 },
      { dataId: '2', status: 0 },
      { dataId: '3', status: 1, message: 'error' },
    ];
    for (const d of datas) {
      if (format === Format.Protobuf) {
        const payload = msg.DlDataResult.encode(d).finish();
        await mqLib.brokerSend(queue, Buffer.from(payload), ContentType.Protobuf);
      } else {
        await mqLib.brokerSend(queue, d);
      }
    }

    const expectCount = mqLib.expectCountAfterNack(datas.length);
    assert.ok(await lib.waitFor(() => handler.dlDataResult.length >= expectCount));
    for (const data of handler.dlDataResult) {
      const d = datas.find((d) => d.dataId === data.dataId);
      assert.deepStrictEqual(data, d);
    }
  };
}

/**
 * Test receiving dldata-result with wrong content.
 */
async function dldataResultWrong() {
  const handler = new AppTestHandler();
  handler.nacked.result = true;
  await newAppMgr(appOpts(), handler);
  const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata-result`, false);

  await mqLib.brokerSend(queue, Buffer.from('{'));
  await mqLib.brokerSend(queue, { dataId: '1', status: '1' });
  await mqLib.brokerSend(queue, { dataId: 1, status: 1 });
  await mqLib.brokerSend(queue, { dataId: '1', status: 1, message: 1 });
  await mqLib.brokerSend(queue, { dataId: '1', status: 1 }, 'text/plain');
  await mqLib.brokerSend(queue, Buffer.from([0xff, 0xff]), ContentType.Protobuf);
  await mqLib.brokerSend(queue, { dataId: 'valid', status: 0 });

  assert.ok(await lib.waitFor(() => handler.dlDataResult.length > 0), 'cannot receive valid data');
  await lib.sleep(200);
  assert.deepStrictEqual(handler.dlDataResult, [{ dataId: 'valid', status: 0 }]);
}

/**
 * Test the trace context propagation of sending and receiving data.
 */
async function traceContext() {
  const { provider, exporter } = lib.setupTracing();
  const tracer = provider.getTracer('test');
  const handler = new AppTestHandler();
  handler.nacked.ul = true;
  const mgr = await newAppMgr(appOpts(), handler);
  const ulQueue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}uldata`, false);
  const recorder = new mqLib.BrokerRecorder();
  await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata`, true, recorder);

  // Receive data with the trace context.
  const span = tracer.startSpan('send-uldata');
  const now = new Date().toISOString();
  const payload = {
    dataId: '1',
    time: now,
    pub: now,
    deviceId: 'device_id1',
    networkId: 'id',
    networkCode: 'code',
    networkAddr: 'addr',
    isPublic: true,
    data: '01',
  };
  await mqLib.brokerSend(ulQueue, payload, undefined, mqLib.traceHeaders(span));
  span.end();
  assert.ok(await lib.waitFor(() => handler.traceIds.length >= 1), 'cannot receive uldata');
  assert.strictEqual(handler.traceIds[0], span.spanContext().traceId);
  // The consumer span ends after the handler.
  const findConsumer = () =>
    exporter.getFinishedSpans().find((s) => s.name === `${QUEUE_PREFIX}uldata`);
  assert.ok(
    await lib.waitFor(() => findConsumer()),
    `no consumer span: ${exporter.getFinishedSpans().map((s) => `${s.name}/${s.instrumentationScope?.name}`)}`,
  );
  const consumer = findConsumer();
  assert.ok(consumer, 'no consumer span');
  assert.strictEqual(consumer.kind, SpanKind.CONSUMER);
  assert.strictEqual(consumer.spanContext().traceId, span.spanContext().traceId);
  assert.strictEqual(consumer.attributes['messaging.destination.name'], `${QUEUE_PREFIX}uldata`);

  // Receive data without the trace context starts a new trace.
  await mqLib.brokerSend(ulQueue, { ...payload, dataId: '2' });
  assert.ok(await lib.waitFor(() => handler.traceIds.length >= 2), 'cannot receive uldata 2');
  assert.ok(handler.traceIds[1]);
  assert.notStrictEqual(handler.traceIds[1], span.spanContext().traceId);

  // Send data with the trace context.
  const data = { correlationId: '1', deviceId: 'device1', data: Buffer.from([1]) };
  let traceId;
  await tracer.startActiveSpan('send-dldata', async (s) => {
    traceId = s.spanContext().traceId;
    await mqLib.sendOk(mgr, 'sendDlData', data);
    s.end();
  });
  assert.ok(await lib.waitFor(() => recorder.messages.length >= 1), 'cannot receive dldata');
  assert.strictEqual(mqLib.headerTraceId(recorder.messages[0].headers), traceId);

  // Send data without the trace context.
  await mqLib.sendOk(mgr, 'sendDlData', { ...data, correlationId: '2' });
  assert.ok(await lib.waitFor(() => recorder.messages.length >= 2), 'cannot receive dldata 2');
  assert.deepStrictEqual(recorder.messages[1].headers, []);
}

module.exports = {
  close,
  dldata,
  dldataResp,
  dldataRespWrong,
  dldataResult,
  dldataResultWrong,
  dldataWrong,
  newDefault,
  newManual,
  newWrongOpts,
  onError,
  traceContext,
  uldata,
  uldataWrong,
  waitReady,
};
