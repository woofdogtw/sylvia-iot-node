'use strict';

const assert = require('assert');

const gmq = require('general-mq');

const { Format } = require('../../mq/constants');
const { Connection } = require('../../mq/lib');
const appMgr = require('./application');
const mqLib = require('./lib');
const netMgr = require('./network');

/**
 * Test `Connection`.
 */
function testConnection() {
  const raw = mqLib.state.engine === 'amqp' ? new gmq.AmqpConnection() : new gmq.MqttConnection();
  const conn = new Connection(raw);
  assert.strictEqual(conn.conn, raw);
  assert.strictEqual(conn.count, 0);

  for (const wrong of [
    undefined,
    null,
    {},
    new gmq.AmqpQueue(
      { name: 'q', isRecv: false, reliable: false, broadcast: false },
      new gmq.AmqpConnection(),
    ),
  ]) {
    assert.throws(() => new Connection(wrong), /invalid `conn`/);
  }
}

/**
 * @param {string} engine `amqp` or `mqtt`.
 * @param {MqVariant} variant
 */
function suite(engine, variant) {
  return function () {
    beforeEach(function () {
      mqLib.state.engine = engine;
      mqLib.state.variant = variant;
    });
    afterEach(mqLib.afterEachFn);

    it('new Connection()', testConnection);

    describe('ApplicationMgr', function () {
      it('new() with default options', appMgr.newDefault);
      it('new() with manual options', appMgr.newManual);
      it('new() with wrong options', appMgr.newWrongOpts);
      it('close()', appMgr.close);
      it('waitReady()', appMgr.waitReady);
      it('onError()', appMgr.onError);
      it('uldata with JSON', appMgr.uldata(Format.Json));
      it('uldata with protobuf', appMgr.uldata(Format.Protobuf));
      it('uldata with wrong content', appMgr.uldataWrong);
      it('dldata with JSON', appMgr.dldata(Format.Json));
      it('dldata with protobuf', appMgr.dldata(Format.Protobuf));
      it('dldata with wrong content', appMgr.dldataWrong);
      it('dldata-resp with JSON', appMgr.dldataResp(Format.Json));
      it('dldata-resp with protobuf', appMgr.dldataResp(Format.Protobuf));
      it('dldata-resp with wrong content', appMgr.dldataRespWrong);
      it('dldata-result with JSON', appMgr.dldataResult(Format.Json));
      it('dldata-result with protobuf', appMgr.dldataResult(Format.Protobuf));
      it('dldata-result with wrong content', appMgr.dldataResultWrong);
      it('trace context', appMgr.traceContext);
    });

    describe('NetworkMgr', function () {
      it('new() with default options', netMgr.newDefault);
      it('new() with manual options', netMgr.newManual);
      it('new() with wrong options', netMgr.newWrongOpts);
      it('close()', netMgr.close);
      it('uldata with JSON', netMgr.uldata(Format.Json));
      it('uldata with protobuf', netMgr.uldata(Format.Protobuf));
      it('uldata with wrong content', netMgr.uldataWrong);
      it('dldata with JSON', netMgr.dldata(Format.Json));
      it('dldata with protobuf', netMgr.dldata(Format.Protobuf));
      it('dldata with wrong content', netMgr.dldataWrong);
      it('dldata-result with JSON', netMgr.dldataResult(Format.Json));
      it('dldata-result with protobuf', netMgr.dldataResult(Format.Protobuf));
      it('dldata-result with wrong content', netMgr.dldataResultWrong);
      it('ctrl with JSON', netMgr.ctrl(Format.Json));
      it('ctrl with protobuf', netMgr.ctrl(Format.Protobuf));
      it('ctrl with wrong content', netMgr.ctrlWrong);
      it('trace context', netMgr.traceContext);
    });
  };
}

module.exports = {
  suite,
};
