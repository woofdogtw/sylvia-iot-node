'use strict';

const api = require('./api');
const middlewares = require('./middlewares');
const mq = require('./mq');
const telemetry = require('./telemetry');

const variants = {
  api: { http: require('../api/http'), user: require('../api/user'), callback: false },
  callbackApi: {
    http: require('../api/callback/http'),
    user: require('../api/callback/user'),
    callback: true,
  },
  mq: {
    ApplicationMgr: require('../mq/application').ApplicationMgr,
    NetworkMgr: require('../mq/network').NetworkMgr,
    callback: false,
  },
  callbackMq: {
    ApplicationMgr: require('../mq/callback/application').ApplicationMgr,
    NetworkMgr: require('../mq/callback/network').NetworkMgr,
    callback: true,
  },
};

describe('Integration Test', function () {
  describe('api', api.suite(variants.api));
  describe('api/callback', api.suite(variants.callbackApi));
  describe('middlewares', middlewares.suite());
  describe('mq - RabbitMQ', mq.suite('amqp', variants.mq));
  describe('mq - EMQX', mq.suite('mqtt', variants.mq));
  describe('mq/callback - RabbitMQ', mq.suite('amqp', variants.callbackMq));
  describe('mq/callback - EMQX', mq.suite('mqtt', variants.callbackMq));
  describe('telemetry', telemetry.suite());
});
