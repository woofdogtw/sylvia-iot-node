'use strict';

const assert = require('assert');

const { SpanKind } = require('@opentelemetry/api');

const { GmqError } = require('general-mq');
const { Errors: GmqErrors, Status } = require('general-mq').constants;

const { ContentType, CtrlOp, Format, MgrStatus } = require('../../mq/constants');
const {
  sylvia_iot: {
    sdk: { v1: msg },
  },
} = require('../../mq/msg/sylvia-iot-sdk');
const lib = require('../lib');
const mqLib = require('./lib');

const { state } = mqLib;

const QUEUE_PREFIX = 'broker.network.unit_code.code_network.';
const PUBLIC_QUEUE_PREFIX = 'broker.network._.code_network.';
const DATA_FNS = ['onDlData', 'onCtrl'];

/**
 * The test handler that NACKs the first data of each kind.
 */
class NetTestHandler {
  constructor() {
    this.statusChanged = false;
    this.statuses = [];
    this.errors = [];
    this.dlData = [];
    this.ctrl = [];
    this.traceIds = [];
    this.nacked = { dl: false, ctrl: false };
  }

  onStatusChange(_mgr, status) {
    this.statusChanged = true;
    this.statuses.push(status);
  }

  onError(_mgr, err) {
    this.errors.push(err);
  }

  async onDlData(_mgr, data) {
    if (!this.nacked.dl) {
      this.nacked.dl = true;
      throw Error('test NACK');
    }
    this.dlData.push(data);
    this.traceIds.push(mqLib.activeTraceId());
  }

  async onCtrl(_mgr, data) {
    if (!this.nacked.ctrl) {
      this.nacked.ctrl = true;
      throw Error('test NACK');
    }
    this.ctrl.push(data);
  }

  /** @returns {Object} The handler of the variant. */
  variant() {
    return mqLib.toVariantHandler(this, DATA_FNS);
  }
}

/** @returns {Options} The default options for tests. */
function netOpts() {
  return {
    unitId: 'unit_id',
    unitCode: 'unit_code',
    id: 'id_network',
    name: 'code_network',
    sharedPrefix: mqLib.SHARED_PREFIX,
  };
}

/**
 * @param {Options} [opts]
 * @param {NetTestHandler} [handler]
 * @returns {Promise<NetworkMgr>}
 */
function newNetMgr(opts, handler) {
  return mqLib.newMgr(
    state.variant.NetworkMgr,
    opts || netOpts(),
    (handler || new NetTestHandler()).variant(),
  );
}

/**
 * Test new managers with default options.
 */
async function newDefault() {
  const handler = new NetTestHandler();
  const mgr = new state.variant.NetworkMgr(
    state.connPool,
    mqLib.hostUri(),
    netOpts(),
    handler.variant(),
  );
  state.mgrs.push(mgr);
  assert.strictEqual(mgr.unitId(), 'unit_id');
  assert.strictEqual(mgr.unitCode(), 'unit_code');
  assert.strictEqual(mgr.id(), 'id_network');
  assert.strictEqual(mgr.name(), 'code_network');
  assert.ok(await lib.waitFor(() => handler.statusChanged), 'status not changed');
  assert.strictEqual(mgr.status(), MgrStatus.Ready);
  assert.deepStrictEqual(handler.statuses, [MgrStatus.Ready]);
  assert.deepStrictEqual(mgr.mqStatus(), {
    uldata: Status.Connected,
    dldata: Status.Connected,
    dldataResp: Status.Closed,
    dldataResult: Status.Connected,
    ctrl: Status.Connected,
  });

  // Public networks without units and the shared connection.
  const opts = { ...netOpts(), unitId: '', unitCode: '' };
  const mgr2 = new state.variant.NetworkMgr(
    state.connPool,
    `${state.engine}://localhost`,
    opts,
    handler.variant(),
  );
  state.mgrs.push(mgr2);
  await mqLib.waitReady(mgr2, lib.WAIT_TIMEOUT);
  assert.strictEqual(mgr2.unitId(), '');
  assert.strictEqual(mgr2.unitCode(), '');
  assert.strictEqual(state.connPool.size, 1);
  assert.strictEqual([...state.connPool.values()][0].count, 8);
}

/**
 * Test new managers with manual options.
 */
async function newManual() {
  const handler = new NetTestHandler();
  const opts = { ...netOpts(), prefetch: 1, persistent: true, format: Format.Protobuf };
  const mgr = await newNetMgr(opts, handler);

  // Managers with different prefetch values use different MQTT connections.
  const opts2 = { ...netOpts(), name: 'code_network2', prefetch: 2, persistent: false };
  const mgr2 = await newNetMgr(opts2, handler);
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
  const { NetworkMgr } = state.variant;
  const handler = new NetTestHandler().variant();
  const uri = mqLib.hostUri();
  const pool = new Map();

  assert.throws(() => new NetworkMgr(null, uri, netOpts(), handler));
  assert.throws(() => new NetworkMgr(pool, null, netOpts(), handler));
  assert.throws(() => new NetworkMgr(pool, uri, null, handler));
  assert.throws(() => new NetworkMgr(pool, uri, netOpts(), null));
  for (const name of ['onStatusChange', ...DATA_FNS]) {
    assert.throws(() => new NetworkMgr(pool, uri, netOpts(), { ...handler, [name]: 1 }), name);
  }
  for (const opts of [
    {},
    { ...netOpts(), unitId: '' },
    { ...netOpts(), unitCode: '' },
    { ...netOpts(), id: '' },
    { ...netOpts(), name: '' },
    { ...netOpts(), prefetch: -1 },
    { ...netOpts(), format: 1 },
  ]) {
    assert.throws(() => new NetworkMgr(pool, uri, opts, handler), JSON.stringify(opts));
  }
  assert.throws(() => new NetworkMgr(pool, 'http://localhost', netOpts(), handler));
  assert.strictEqual(pool.size, 0);
}

/**
 * Test `close()`.
 */
async function close() {
  const handler = new NetTestHandler();
  const mgr = await newNetMgr(netOpts(), handler);
  const statusCount = handler.statuses.length;
  await mqLib.closeMgr(mgr);
  state.mgrs.splice(state.mgrs.indexOf(mgr), 1);
  assert.strictEqual(state.connPool.size, 0);
  await lib.sleep(100);
  assert.strictEqual(handler.statuses.length, statusCount);
  await mqLib.closeMgr(mgr);
}

/**
 * Test generating uldata.
 *
 * @param {Format} format
 */
function uldata(format) {
  return async function () {
    const mgr = await newNetMgr({ ...netOpts(), format });
    const recorder = new mqLib.BrokerRecorder();
    await mqLib.newBrokerQueue(`${QUEUE_PREFIX}uldata`, true, recorder);

    const now = Date.now();
    const data1 = {
      time: new Date(now),
      networkAddr: 'addr1',
      data: Buffer.from([1]),
      extension: { key: 'value' },
    };
    const data2 = { time: new Date(now + 1), networkAddr: 'addr2', data: Buffer.alloc(0) };
    await mqLib.sendOk(mgr, 'sendUlData', data1);
    await mqLib.sendOk(mgr, 'sendUlData', data2);

    assert.ok(await lib.waitFor(() => recorder.messages.length >= 2), 'cannot receive uldata');
    for (const m of recorder.messages) {
      let data;
      if (format === Format.Protobuf) {
        assert.strictEqual(m.contentType, ContentType.Protobuf);
        const d = msg.NetworkUlData.decode(m.payload);
        data = {
          time: new Date(Number(d.time)),
          networkAddr: d.networkAddr,
          data: Buffer.from(d.data),
        };
        if (Object.hasOwn(d, 'extension')) {
          data.extension = JSON.parse(Buffer.from(d.extension).toString());
        }
      } else {
        assert.strictEqual(m.contentType, null);
        data = JSON.parse(m.payload.toString());
        data.time = new Date(data.time);
        data.data = Buffer.from(data.data, 'hex');
      }
      assert.deepStrictEqual(data, data.networkAddr === 'addr1' ? data1 : data2);
    }
  };
}

/**
 * Test sending uldata with wrong content.
 */
async function uldataWrong() {
  const mgr = await newNetMgr();
  const data = { time: new Date(), networkAddr: 'addr', data: Buffer.from([0]) };
  for (const wrong of [
    null,
    [],
    { ...data, time: 1 },
    { ...data, time: new Date('') },
    { ...data, networkAddr: '' },
    { ...data, networkAddr: 1 },
    { ...data, data: '00' },
    { ...data, extension: [] },
  ]) {
    const err = await mqLib.send(mgr, 'sendUlData', wrong);
    assert.ok(err instanceof Error, JSON.stringify(wrong));
  }
  if (state.engine === 'mqtt') {
    const err = await mqLib.send(mgr, 'sendUlData', { ...data, data: Buffer.alloc(1024 * 1024) });
    assert.ok(err instanceof GmqError && err.code === GmqErrors.PacketTooLarge, `${err}`);
  }
  if (state.variant.callback) {
    assert.throws(() => mgr.sendUlData(data, 1));
  }
}

/**
 * Test receiving dldata.
 *
 * @param {Format} format
 */
function dldata(format) {
  return async function () {
    const handler = new NetTestHandler();
    await newNetMgr(netOpts(), handler);
    const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata`, false);

    const now = Date.now();
    const datas = [
      { dataId: '1', pub: now, expiresIn: 1000, networkAddr: 'addr1', data: Buffer.from([1]) },
      {
        dataId: '2',
        pub: now + 1,
        expiresIn: 2000,
        networkAddr: 'addr2',
        data: Buffer.from([2]),
        extension: { key: 'value' },
      },
      { dataId: '3', pub: now + 2, expiresIn: 0, networkAddr: 'addr3', data: Buffer.alloc(0) },
    ];
    for (const d of datas) {
      if (format === Format.Protobuf) {
        const payload = msg.NetworkDlData.encode({
          ...d,
          extension: d.extension ? Buffer.from(JSON.stringify(d.extension)) : undefined,
        }).finish();
        await mqLib.brokerSend(queue, Buffer.from(payload), ContentType.Protobuf);
      } else {
        await mqLib.brokerSend(queue, {
          ...d,
          pub: new Date(d.pub).toISOString(),
          data: d.data.toString('hex'),
        });
      }
    }

    const expectCount = mqLib.expectCountAfterNack(datas.length);
    assert.ok(
      await lib.waitFor(() => handler.dlData.length >= expectCount),
      `received ${handler.dlData.length}/${expectCount}`,
    );
    for (const data of handler.dlData) {
      const d = datas.find((d) => d.dataId === data.dataId);
      assert.ok(d, `receive wrong data ${data.dataId}`);
      assert.deepStrictEqual(data, { ...d, pub: new Date(d.pub), extension: d.extension });
    }
  };
}

/**
 * Test receiving dldata with wrong content.
 */
async function dldataWrong() {
  const handler = new NetTestHandler();
  handler.nacked.dl = true;
  await newNetMgr(netOpts(), handler);
  const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata`, false);

  const valid = {
    dataId: '1',
    pub: new Date().toISOString(),
    expiresIn: 1000,
    networkAddr: 'addr',
    data: '01',
  };
  await mqLib.brokerSend(queue, Buffer.from('{'));
  await mqLib.brokerSend(queue, { ...valid, dataId: 1 });
  await mqLib.brokerSend(queue, { ...valid, pub: 'time' });
  await mqLib.brokerSend(queue, { ...valid, expiresIn: '1' });
  await mqLib.brokerSend(queue, { ...valid, networkAddr: 1 });
  await mqLib.brokerSend(queue, { ...valid, data: 'g' });
  await mqLib.brokerSend(queue, { ...valid, extension: 'value' });
  await mqLib.brokerSend(queue, valid, 'text/plain');
  await mqLib.brokerSend(queue, Buffer.from([0xff, 0xff]), ContentType.Protobuf);
  const payload = msg.NetworkDlData.encode({ dataId: '1', extension: Buffer.from('{') }).finish();
  await mqLib.brokerSend(queue, Buffer.from(payload), ContentType.Protobuf);
  await mqLib.brokerSend(queue, { ...valid, dataId: 'valid' });

  assert.ok(await lib.waitFor(() => handler.dlData.length > 0), 'cannot receive valid data');
  await lib.sleep(200);
  assert.deepStrictEqual(
    handler.dlData.map((d) => d.dataId),
    ['valid'],
  );
}

/**
 * Test generating dldata-result.
 *
 * @param {Format} format
 */
function dldataResult(format) {
  return async function () {
    const mgr = await newNetMgr({ ...netOpts(), format });
    const recorder = new mqLib.BrokerRecorder();
    await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata-result`, true, recorder);

    const datas = [
      { dataId: '1', status: -1 },
      { dataId: '2', status: 0 },
      { dataId: '3', status: 1, message: 'error' },
    ];
    for (const d of datas) {
      await mqLib.sendOk(mgr, 'sendDlDataResult', d);
    }

    assert.ok(await lib.waitFor(() => recorder.messages.length >= datas.length));
    for (const m of recorder.messages) {
      let data;
      if (format === Format.Protobuf) {
        assert.strictEqual(m.contentType, ContentType.Protobuf);
        const d = msg.DlDataResult.decode(m.payload);
        data = { dataId: d.dataId, status: d.status };
        if (Object.hasOwn(d, 'message')) {
          data.message = d.message;
        }
      } else {
        assert.strictEqual(m.contentType, null);
        data = JSON.parse(m.payload.toString());
      }
      assert.deepStrictEqual(
        data,
        datas.find((d) => d.dataId === data.dataId),
      );
    }
  };
}

/**
 * Test sending dldata-result with wrong content.
 */
async function dldataResultWrong() {
  const mgr = await newNetMgr();
  for (const wrong of [
    null,
    [],
    { dataId: '', status: 0 },
    { dataId: 1, status: 0 },
    { dataId: '1' },
    { dataId: '1', status: 1.5 },
    { dataId: '1', status: 0, message: 1 },
  ]) {
    const err = await mqLib.send(mgr, 'sendDlDataResult', wrong);
    assert.ok(err instanceof Error, JSON.stringify(wrong));
  }
  if (state.engine === 'mqtt') {
    const data = { dataId: '1', status: 0, message: 'a'.repeat(1024 * 1024) };
    const err = await mqLib.send(mgr, 'sendDlDataResult', data);
    assert.ok(err instanceof GmqError && err.code === GmqErrors.PacketTooLarge, `${err}`);
  }
}

/**
 * Test receiving ctrl.
 *
 * @param {Format} format
 */
function ctrl(format) {
  return async function () {
    const handler = new NetTestHandler();
    handler.nacked.ctrl = true;
    await newNetMgr({ ...netOpts(), unitId: '', unitCode: '' }, handler);
    const queue = await mqLib.newBrokerQueue(`${PUBLIC_QUEUE_PREFIX}ctrl`, false);

    const now = Date.now();
    const datas = [
      [CtrlOp.AddDevice, 'addDevice', { networkAddr: 'addr1' }],
      [CtrlOp.AddDeviceBulk, 'addDeviceBulk', { networkAddrs: ['addr2', 'addr3'] }],
      [CtrlOp.AddDeviceRange, 'addDeviceRange', { startAddr: '0001', endAddr: '0002' }],
      [CtrlOp.DelDevice, 'delDevice', { networkAddr: 'addr4' }],
      [CtrlOp.DelDeviceBulk, 'delDeviceBulk', { networkAddrs: [] }],
      [CtrlOp.DelDeviceRange, 'delDeviceRange', { startAddr: '0003', endAddr: '0004' }],
    ];
    for (const [i, [operation, pbField, value]] of datas.entries()) {
      if (format === Format.Protobuf) {
        const payload = msg.NetworkCtrl.encode({ time: now + i, [pbField]: value }).finish();
        await mqLib.brokerSend(queue, Buffer.from(payload), 'application/protobuf');
      } else {
        await mqLib.brokerSend(queue, {
          operation,
          time: new Date(now + i).toISOString(),
          new: value,
        });
      }
    }

    assert.ok(
      await lib.waitFor(() => handler.ctrl.length >= datas.length),
      `received ${handler.ctrl.length}/${datas.length}`,
    );
    assert.deepStrictEqual(
      handler.ctrl,
      datas.map(([operation, , value], i) => ({ operation, time: new Date(now + i), new: value })),
    );
  };
}

/**
 * Test receiving ctrl with wrong content.
 */
async function ctrlWrong() {
  const handler = new NetTestHandler();
  handler.nacked.ctrl = true;
  await newNetMgr(netOpts(), handler);
  const queue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}ctrl`, false);

  const time = new Date().toISOString();
  await mqLib.brokerSend(queue, Buffer.from('{'));
  await mqLib.brokerSend(queue, { operation: 'unknown', time, new: {} });
  await mqLib.brokerSend(queue, { operation: CtrlOp.AddDevice, time: 'time', new: {} });
  await mqLib.brokerSend(queue, { operation: CtrlOp.AddDevice, time });
  await mqLib.brokerSend(queue, { operation: CtrlOp.AddDevice, time, new: { networkAddr: 1 } });
  await mqLib.brokerSend(queue, { operation: CtrlOp.AddDeviceBulk, time, new: {} });
  await mqLib.brokerSend(queue, {
    operation: CtrlOp.AddDeviceBulk,
    time,
    new: { networkAddrs: [1] },
  });
  await mqLib.brokerSend(queue, {
    operation: CtrlOp.AddDeviceRange,
    time,
    new: { startAddr: 'a' },
  });
  await mqLib.brokerSend(queue, Buffer.from([0xff, 0xff]), ContentType.Protobuf);
  // No operation.
  const payload = msg.NetworkCtrl.encode({ time: 1 }).finish();
  await mqLib.brokerSend(queue, Buffer.from(payload), ContentType.Protobuf);
  await mqLib.brokerSend(queue, {
    operation: CtrlOp.DelDevice,
    time,
    new: { networkAddr: 'valid' },
  });

  assert.ok(await lib.waitFor(() => handler.ctrl.length > 0), 'cannot receive valid data');
  await lib.sleep(200);
  assert.deepStrictEqual(
    handler.ctrl.map((d) => d.new),
    [{ networkAddr: 'valid' }],
  );
}

/**
 * Test the trace context propagation of sending and receiving data. Sending data in handlers
 * continues the trace of the received data.
 */
async function traceContext() {
  const { exporter, provider } = lib.setupTracing();
  const tracer = provider.getTracer('test');
  const handler = new NetTestHandler();
  handler.nacked.dl = true;
  let mgr;
  const variantHandler = handler.variant();
  const onDlData = variantHandler.onDlData;
  // Send the result in the handler.
  const sendResult = (m, data) =>
    mqLib.sendOk(m, 'sendDlDataResult', { dataId: data.dataId, status: 0 });
  if (state.variant.callback) {
    variantHandler.onDlData = (m, data, callback) => {
      sendResult(m, data).then(() => onDlData(m, data, callback), callback);
    };
  } else {
    variantHandler.onDlData = async (m, data) => {
      await sendResult(m, data);
      await onDlData(m, data);
    };
  }
  mgr = await mqLib.newMgr(state.variant.NetworkMgr, netOpts(), variantHandler);
  const dlQueue = await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata`, false);
  const recorder = new mqLib.BrokerRecorder();
  await mqLib.newBrokerQueue(`${QUEUE_PREFIX}dldata-result`, true, recorder);
  const ulRecorder = new mqLib.BrokerRecorder();
  await mqLib.newBrokerQueue(`${QUEUE_PREFIX}uldata`, true, ulRecorder);

  const span = tracer.startSpan('send-dldata');
  const traceId = span.spanContext().traceId;
  const payload = {
    dataId: '1',
    pub: new Date().toISOString(),
    expiresIn: 1000,
    networkAddr: 'addr',
    data: '01',
  };
  await mqLib.brokerSend(dlQueue, payload, undefined, mqLib.traceHeaders(span));
  span.end();
  assert.ok(await lib.waitFor(() => handler.traceIds.length >= 1), 'cannot receive dldata');
  assert.strictEqual(handler.traceIds[0], traceId);
  assert.ok(await lib.waitFor(() => recorder.messages.length >= 1), 'cannot receive result');
  assert.strictEqual(mqLib.headerTraceId(recorder.messages[0].headers), traceId);
  // The consumer span ends after the handler.
  const findConsumer = () =>
    exporter.getFinishedSpans().find((s) => s.name === `${QUEUE_PREFIX}dldata`);
  assert.ok(
    await lib.waitFor(() => findConsumer()),
    `no consumer span: ${exporter.getFinishedSpans().map((s) => `${s.name}/${s.instrumentationScope?.name}`)}`,
  );
  const consumer = findConsumer();
  assert.ok(consumer, 'no consumer span');
  assert.strictEqual(consumer.kind, SpanKind.CONSUMER);
  assert.strictEqual(consumer.spanContext().traceId, traceId);

  // Send uldata in the active span and without spans.
  let ulTraceId;
  const data = { time: new Date(), networkAddr: 'addr', data: Buffer.from([1]) };
  await tracer.startActiveSpan('send-uldata', async (s) => {
    ulTraceId = s.spanContext().traceId;
    await mqLib.sendOk(mgr, 'sendUlData', data);
    s.end();
  });
  await mqLib.sendOk(mgr, 'sendUlData', data);
  assert.ok(await lib.waitFor(() => ulRecorder.messages.length >= 2), 'cannot receive uldata');
  assert.strictEqual(mqLib.headerTraceId(ulRecorder.messages[0].headers), ulTraceId);
  assert.deepStrictEqual(ulRecorder.messages[1].headers, []);
}

module.exports = {
  close,
  ctrl,
  ctrlWrong,
  dldata,
  dldataResult,
  dldataResultWrong,
  dldataWrong,
  newDefault,
  newManual,
  newWrongOpts,
  traceContext,
  uldata,
  uldataWrong,
};
