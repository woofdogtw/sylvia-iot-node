# Sylvia-IoT Node.js SDK

[![npm](https://img.shields.io/npm/v/sylvia-iot-sdk.svg?logo=npm)](https://www.npmjs.com/package/sylvia-iot-sdk)
[![Documentation](https://img.shields.io/badge/docs-ok.svg)](https://woofdogtw.github.io/sylvia-iot-node/apidocs/sdk/)
![CI](https://github.com/woofdogtw/sylvia-iot-node/actions/workflows/build-test.yaml/badge.svg)
[![Coverage](https://raw.githubusercontent.com/woofdogtw/sylvia-iot-node/gh-pages/docs/coverage/sdk/badge.svg)](https://woofdogtw.github.io/sylvia-iot-node/coverage/sdk/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

> This is the Node.js implementation (the original project is [**here**](https://github.com/woofdogtw/sylvia-iot-core/tree/main/sylvia-iot-sdk)).

SDK for developing networks (adapters) and applications on Sylvia-IoT. The SDK contains:

- `api`: utilities for accessing Sylvia-IoT **coremgr** APIs.
  - `api/callback`: the callback format APIs.
- `middlewares`: middlewares.
  - `auth`: token authentication.
- `mq`: managers for managing network/application connections/queues by using `general-mq`.
  - `mq/callback`: the callback format APIs.
  - `mq/msg`: Protocol Buffers messages of application and network queues.
- `telemetry`: one-call OpenTelemetry setup to export spans with OTLP over HTTP.

This version works with [sylvia-iot-core](https://github.com/woofdogtw/sylvia-iot-core) v0.5.
Managers with the JSON format (the default) also work with sylvia-iot-core v0.4 and earlier.

# Notes

- Managers do not emit events. Pass a handler object with `onStatusChange()`, the optional
  `onError()` and the data handlers. Data handlers are `async` functions: resolving ACKs the data
  and rejecting (throwing) NACKs it. Invalid data is ACKed and dropped.
- Use `waitReady()` to wait for all queues of a manager to be connected.
- Sending functions such as `sendDlData()` validate and check the message size synchronously, and
  then send the data in the background. Errors such as `PacketTooLarge` are thrown immediately.
- `prefetch` of the options is also the MQTT receive maximum. Managers with different `prefetch`
  values use different MQTT connections.
- Set `format` of the options to `protobuf` to send Protocol Buffers messages. Managers receive both
  JSON and Protocol Buffers messages by the content type of each message.
- `api.Client.request()` throws `Oauth2Error` for errors of the OAuth2 token API. Use
  `newHttpAgent()` for the timeouts and TLS options of other HTTP clients and `authMiddleware()`.

# OpenTelemetry

Modules of the SDK use the OpenTelemetry API only and do nothing without a tracer provider. They
propagate the W3C trace context with HTTP headers and message queue headers, and data handlers of
managers run in consumer spans of received messages. Call `init()` of `telemetry` to export spans:

```javascript
const telemetry = require('sylvia-iot-sdk/telemetry');

const shutdown = telemetry.init({
  endpoint: 'http://localhost:4318',
  serviceName: 'my-adapter',
});
// Before exiting the process.
await shutdown();
```

# Protocol Buffers

The `mq/msg` module is generated from `proto/sylvia-iot-sdk.proto`, which is the same as the
`sylvia-iot-sdk/proto/sylvia-iot-sdk.proto` of sylvia-iot-core. Run `proto/gen.sh` in this
directory to generate it again.

# Test

Please prepare the brokers of [general-mq](../general-mq#test) and run
[sylvia-iot-core](https://github.com/woofdogtw/sylvia-iot-core) with
`.github/workflows/files/config.json5` and the database of `.github/workflows/files/test.db.sql`
at **localhost** for testing. Then run the test:

    $ npm run test
