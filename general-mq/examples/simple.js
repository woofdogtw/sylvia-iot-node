'use strict';

const gmq = require('..');
const callbackGmq = require('../lib/callback');
const { Events } = gmq.constants;

const TEST_RELIABLE = true;
const TEST_BROADCAST = true;

const useCallback = 'RUN_CALLBACK' in process.env;
const useMqtt = 'RUN_MQTT' in process.env;
const engines = useCallback ? callbackGmq : gmq;
main(useMqtt ? engines.mqtt : engines.amqp);

async function main(engine) {
  const conn1 = new engine.Connection();
  conn1.on(Events.Status, (status) => console.log(`connection 1 status: ${statusStr(status)}`));
  conn1.on(Events.Error, (err) => console.log(`connection 1 error: ${err}`));

  // MQTT uses one connection for one queue, or both the sender and receivers receive packets.
  let conn2 = conn1;
  let conn3 = conn1;
  if (useMqtt) {
    conn2 = new engine.Connection();
    conn2.on(Events.Status, (status) => console.log(`connection 2 status: ${statusStr(status)}`));
    conn2.on(Events.Error, (err) => console.log(`connection 2 error: ${err}`));
    conn3 = new engine.Connection();
    conn3.on(Events.Status, (status) => console.log(`connection 3 status: ${statusStr(status)}`));
    conn3.on(Events.Error, (err) => console.log(`connection 3 error: ${err}`));
  }
  const conns = [...new Set([conn1, conn2, conn3])];

  const opts = {
    name: 'test',
    isRecv: false,
    reliable: TEST_RELIABLE,
    broadcast: TEST_BROADCAST,
    reconnectMillis: 1000,
    prefetch: 10,
    sharedPrefix: '$share/general-mq/',
  };
  const sendQueue = new engine.Queue(opts, conn1);
  watchQueue(sendQueue, 'send');
  sendQueue.connect();

  for (const [name, conn] of [
    ['recv1', conn2],
    ['recv2', conn3],
  ]) {
    const recvQueue = new engine.Queue({ ...opts, isRecv: true }, conn);
    watchQueue(recvQueue, name);
    recvQueue.setMsgHandler(useCallback ? msgHandlerCallback(name) : msgHandler(name));
    recvQueue.connect();
  }

  for (;;) {
    for (const conn of conns) {
      conn.connect();
    }
    for (let count = 0; count < 10; count++) {
      const str = `count ${count}`;
      try {
        if (useCallback) {
          await new Promise((resolve, reject) => {
            sendQueue.sendMsg(Buffer.from(str), (err) => (err ? reject(err) : resolve()));
          });
        } else {
          await sendQueue.sendMsg(Buffer.from(str));
        }
        console.log(`send ${str} ok`);
      } catch (err) {
        console.log(`send ${str} error: ${err}`);
      }
      await new Promise((resolve) => setTimeout(resolve, 2000));
    }
    for (const conn of conns) {
      if (useCallback) {
        await new Promise((resolve) => conn.close(resolve));
      } else {
        await conn.close();
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
}

function statusStr(status) {
  return status.description.toLowerCase();
}

function watchQueue(queue, name) {
  queue.on(Events.Status, (status) => console.log(`queue ${name} status: ${statusStr(status)}`));
  queue.on(Events.Error, (err) => console.log(`queue ${name} error: ${err}`));
}

// Receivers MUST acknowledge every message.
function msgHandler(name) {
  return async function (_queue, msg) {
    console.log(`queue ${name} received ${msg.payload.toString()}`);
    try {
      await msg.ack();
      console.log(`queue ${name} ack ok`);
    } catch (err) {
      console.log(`queue ${name} ack error: ${err}`);
    }
  };
}

function msgHandlerCallback(name) {
  return function (queue, msg) {
    console.log(`queue ${name} received ${msg.payload.toString()}`);
    queue.ack(msg, (err) => {
      console.log(`queue ${name} ack ${err ? `error: ${err}` : 'ok'}`);
    });
  };
}
