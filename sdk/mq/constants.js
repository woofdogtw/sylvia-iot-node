'use strict';

module.exports = {
  /**
   * Content types of messages.
   *
   * @name ContentType
   * @readonly
   * @enum {string}
   */
  ContentType: {
    /** JSON messages. Messages without the content type are also JSON. */
    Json: 'application/json',
    /** Protobuf messages. */
    Protobuf: 'application/x-protobuf',
  },
  /**
   * Control message operations.
   *
   * @name CtrlOp
   * @readonly
   * @enum {string}
   */
  CtrlOp: {
    AddDevice: 'add-device',
    AddDeviceBulk: 'add-device-bulk',
    AddDeviceRange: 'add-device-range',
    DelDevice: 'del-device',
    DelDeviceBulk: 'del-device-bulk',
    DelDeviceRange: 'del-device-range',
  },
  /**
   * Errors.
   *
   * @name Errors
   * @readonly
   * @enum {string}
   */
  Errors: {
    ErrParamCorrId: 'the `correlationId` must be a non-empty string',
    ErrParamDataId: 'the `dataId` must be a non-empty string',
    ErrParamAppDev:
      'one of `deviceId` or [`networkCode`, `networkAddr`] pair must be provided with non-empty string',
    ErrParamNetDev: '`networkAddr` must be a non-empty string',
    /** The same as `ErrParamAppDev` for compatibility. */
    ErrParamDev:
      'one of `deviceId` or [`networkCode`, `networkAddr`] pair must be provided with non-empty string',
  },
  /**
   * Message formats of `Options.format`.
   *
   * @name Format
   * @readonly
   * @enum {string}
   */
  Format: {
    /** JSON format. */
    Json: 'json',
    /** Protobuf format. See `proto/sylvia-iot-sdk.proto` and `mq/msg`. */
    Protobuf: 'protobuf',
  },
  /**
   * ApplicationMgr/NetworkMgr status.
   *
   * @name MgrStatus
   * @readonly
   * @enum {Symbol}
   */
  MgrStatus: {
    /** One or more queues are not connected. */
    NotReady: Symbol('NotReady'),
    /** All queues are connected. */
    Ready: Symbol('Ready'),
  },
  /**
   * Support application/network host schemes.
   */
  SupportSchemes: ['amqp', 'amqps', 'mqtt', 'mqtts'],
};
