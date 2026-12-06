'use strict';

const gmq = require('..');
const conn = require('./common-connection');
const queue = require('./common-queue');
const callback = require('./callback');
const lib = require('./lib');

describe('amqp', function () {
  const engine = gmq.amqp;

  describe('AmqpConnection', function () {
    it('new with default', conn.newDefault(engine));
    it('new with zero', conn.newZero(engine));
    it('new with wrong opts', conn.newWrongOpts(engine));
    it('new with wrong URIs', conn.newWrongUri(engine));

    it('status()', conn.properties(engine));

    it('connect() without handler', conn.connectNoHandler(engine));
    it('connect() with handler', conn.connectWithHandler(engine));
    it('connect() after connect()', conn.connectAfterConnect(engine));
    it('connect() with timeout', conn.connectTimeout(engine));
    it('connect() with reconnect', conn.connectReconnect(engine));
    it('connect() with IPv6', conn.connectIPv6(engine));
    it('connect() with TLS', conn.connectTLS(engine));
    it('connectAsync()', conn.connectAsync(engine));
    it('connectAsync() with errors and timeout', conn.connectAsyncError(engine));
    it('status events for closing by the broker', conn.statusClosedByBroker(engine));

    it('close()', conn.close(engine));
    it('close() after close()', conn.closeAfterClose(engine));

    afterEach(conn.afterEach);
  });

  describe('AmqpQueue', function () {
    it('new with default', queue.newDefault(engine));
    it('new with zero', queue.newZero(engine));
    it('new with wrong opts', queue.newWrongOpts(engine));

    it('name(), isRecv(), status()', queue.properties(engine));

    it('connect() without handler', queue.connectNoHandler(engine));
    it('connect() with handler', queue.connectWithHandler(engine));
    it('connect() after connect()', queue.connectAfterConnect(engine));
    it('setMsgHandler()', queue.setMsgHandler(engine));
    it('connectAsync()', queue.connectAsync(engine));
    it('declare errors', queue.amqpDeclareError());
    it('status events for closing by the broker', queue.amqpStatusClosedByBroker());

    it('close()', queue.close(engine));
    it('close() after close()', queue.closeAfterClose(engine));

    it('sendMsg() errors', queue.sendError(engine));

    afterEach(queue.afterEach);
    afterEach(lib.removeRabbitmqQueues);
  });

  describe('Scenarios', function () {
    it('reconnect', queue.reconnect(engine));
    it('queue deleted by the broker', queue.amqpQueueDeleted());

    it('unicast 1 to 1', queue.dataUnicast1to1(engine));
    it('unicast 1 to 3', queue.dataUnicast1to3(engine));
    it('broadcast 1 to 1', queue.dataBroadcast1to1(engine));
    it('broadcast 1 to 3', queue.dataBroadcast1to3(engine));

    it('reliable', queue.dataReliable(engine));
    it('best effort', queue.dataBestEffort(engine));
    it('persistent', queue.dataReliable(engine, true));
    it('nack', queue.dataNack(engine));
    it('content type and headers', queue.dataContentType(engine));

    it('publisher confirms', queue.amqpDataConfirm());
    it('publisher confirms with the channel closed', queue.amqpDataConfirmClosed());
    it('publisher confirm timeout', queue.amqpConfirmTimeout());

    afterEach(queue.afterEach);
    afterEach(lib.removeRabbitmqQueues);
  });

  describe('callback', function () {
    it('connection', callback.connection(engine));
    it('queue', callback.queue(engine));

    afterEach(callback.afterEach);
    afterEach(lib.removeRabbitmqQueues);
  });
});
