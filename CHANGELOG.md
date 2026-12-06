# Changelog

## 0.3.0 - 2026-12-06

Works with [sylvia-iot-core](https://github.com/woofdogtw/sylvia-iot-core) v0.5. Applications and networks that use the JSON format also work with sylvia-iot-core v0.4 and earlier.

### Added

- **MQTT 5**: MQTT connections use MQTT 5 instead of MQTT 3.1.1. The broker MUST support MQTT 5.
  - **general-mq**: Add `maxPacketSize` (default 1 MiB), `receiveMaximum` and `cleanSession` to `MqttConnection` options, and `checkMsgSize()` to `MqttQueue`. Sending messages larger than the maximum packet size throws `PacketTooLarge`.
- **Message properties**: Send and receive the content type and headers of messages.
  - **general-mq**: Add `MsgProps` for `sendMsg()`, and `contentType` and `headers` to messages. Headers are AMQP message headers or MQTT 5 user properties.
- **Reliable publishing**: The reliable `sendMsg()` waits for the AMQP publisher confirm or the MQTT PUBACK.
  - **general-mq**: Add `confirmTimeoutMillis` (default 10 seconds) to queue options. Unicast messages that cannot be routed to a receiver throw `Unroutable`, and rejected messages throw `Nacked`.
- **Connection status**:
  - **general-mq**: Add `connectAsync()` to connections and queues to wait for the connected status, the first error or the timeout. Add `ack()` and `nack()` to messages.
  - **sdk**: Add `waitReady()` to `ApplicationMgr` and `NetworkMgr`, and `onError()` to their handlers.
- **TLS options**: Support self-signed certificates and skipping certificate verification.
  - **general-mq**: Add `tlsOptions` to `AmqpConnection` and `MqttConnection` options.
  - **sdk**: Add `tlsOptions` to manager options and `api/http` client options.
- **HTTP client timeouts**: HTTP clients time out after 10 seconds of connecting and 30 seconds of idle between reads.
  - **sdk**: Add `connectTimeoutMillis`, `readTimeoutMillis` and `tlsOptions` to `api/http` client options, and `newHttpAgent()` for other HTTP clients. `authMiddleware()` takes the agent.
- **Protocol Buffers**: Application and network queues support Protocol Buffers messages besides JSON. Receivers detect the format by the content type of each message.
  - **sdk**: Add `format` to manager options for messages that managers send to the broker. Add the `mq/msg` module generated from `proto/sylvia-iot-sdk.proto` by `proto/gen.sh`.
- **OpenTelemetry**: Propagate the W3C trace context with HTTP headers and message queue headers, and create consumer spans of received messages. Modules use the OpenTelemetry API only and do nothing without a tracer provider.
  - **sdk**: Add the `telemetry` module to export spans with OTLP over HTTP with one call of `telemetry.init()`.

### Changed

- **Breaking changes**:
  - **general-mq**:
    - Errors are `GmqError` objects. Use `err.code` with `constants.Errors`, whose names are the same as Rust.
    - `sendMsg()` takes `MsgProps` as the second argument.
    - `tlsOptions` replaces the `insecure` option of connections. Use `{ rejectUnauthorized: false }` to skip certificate verification.
    - Receivers MUST call `ack()` or `nack()` for every message.
  - **sdk**:
    - Managers do not extend `EventEmitter`. The handler requires `onStatusChange()`, and data handlers are `async` functions that NACK the data by rejecting (throwing).
    - Sending functions of managers are synchronous. They validate and check the message size, then send the data in the background.
    - `api/http` uses [undici](https://github.com/nodejs/undici) instead of superagent. `request()` throws `Oauth2Error` for errors of the OAuth2 token API, and `api/user` functions throw `ApiError`.
    - `mq/lib` exports only `Connection` as Rust. `getConnection()`, `removeConnection()` and `newDataQueues()` are internal.
    - `prefetch` of manager options is also the MQTT receive maximum. Managers with different prefetch values use different MQTT connections.
- Update dependencies and remove `async`, `randomstring` and `superagent`. The minimum Node.js version is 24.15.0.
- **CI**: Run brokers with the test certificate for TLS tests, and load modules with the minimum Node.js version. Coverage badges are generated from the nyc summary instead of lcov, and show the line coverage percentage again.

### Fixed

- **sdk**:
  - Sending functions of managers throw errors for messages that are too large.
  - Closing a manager twice does not release the shared connection twice.
  - The authentication middleware rejects multiple `Authorization` headers.
  - Tests use PKCE to get tokens from sylvia-iot-core v0.5.

## 0.2.4 - 2026-03-20

### Changed

- Update dependencies.

### Fixed

- Fix for AI code review.
  - **general-mq**: Fix missing `new` keyword for SdkError in MQTT queue.
  - **general-mq**: Fix missing `persistent` option in AMQP reliable publish.
  - **general-mq**: Fix connection listener leak on queue close.
  - **general-mq**: Fix broadcast queue using wrong property (`q.name` → `q.queue`).
  - **general-mq**: Fix race conditions of `close()` interleaving with `#innerConnect()`.
  - **general-mq**: Add `Disconnected` state transition to match Rust implementation.
  - **general-mq**: Fix AMQP connect timeout option not being passed.
  - **sdk**: Fix missing `new` keyword for SdkError in HTTP API.
  - **sdk**: Fix `user.js` returning error object instead of throwing.
  - **sdk**: Fix wrong variable reference (`body` → `res.body`) in user API.
  - **sdk**: Fix wrong variable reference (`res.statusCode` → `authRes.statusCode`) in auth middleware.
  - **sdk**: Fix `sendDlData` validation allowing empty networkCode/networkAddr.
  - **sdk**: Fix `#gmqStatusHandler` receiving wrong parameter count.
  - **sdk**: Fix `removeConnection` closing connection regardless of reference count.

## 0.2.3 - 2025-11-28

### Changed

- Fix GitHub Release permission for GitHub Actions.

## 0.2.2 - 2025-11-28

### Changed

- Fix GitHub Release permission for GitHub Actions.

## 0.2.1 - 2025-11-28

### Changed

- Update dependencies and fix vulnerabilities.
- Update NPM package release flow with trusted publishing.

## 0.2.0 - 2025-07-16

### Changed

- **breaking**: Use `async`/`await` to replace callback. Callback APIs are moved:
  - From `general-mq/lib` to `general-mq/lib/callback`.
  - From `sdk/api` to `sdk/api/callback`.
  - From `sdk/mq` to `sdk/mq/callback`.
- Update dependencies.

## 0.1.7 - 2025-06-13

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.6 - 2025-03-21

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.5 - 2024-12-20

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.4 - 2024-08-30

### Changed

- Update dependencies.
- Use release branch for NPM and GitHub Releases.

## 0.1.3 - 2024-08-02

### Fixed

- Fix CI for releasing SBOM.

## 0.1.2 - 2024-08-02

### Added

- Add SBOM (SPDX and CycloneDX JSON using `npm sbom`) for Releases. See `sbom.tar.xz` in Releases.

### Changed

- Update dependencies.

## 0.1.1 - 2024-06-21

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.0 - 2024-05-17

### Changed

- Update CI tools.
- Update dependencies and fix vulnerabilities.

## 0.0.3 - 2023-08-27

### Fixed

- Fix README contents.
- Fix README NPM link.

## 0.0.2 - 2023-08-26

### Changed

- Modify test code back to localhost instead of 127.0.0.1 for sylvia-iot-core v0.0.31.

## 0.0.1 - 2023-08-26

### Added

- The first release.
