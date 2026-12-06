/*eslint-disable block-scoped-var, id-length, no-control-regex, no-magic-numbers, no-mixed-operators, no-prototype-builtins, no-redeclare, no-shadow, no-var, sort-vars, default-case, jsdoc/require-param*/
"use strict";

var $protobuf = require("protobufjs/minimal");

// Common aliases
var $Reader = $protobuf.Reader, $Writer = $protobuf.Writer, $util = $protobuf.util;
var $Object = $util.global.Object, $undefined = $util.global.undefined, $Error = $util.global.Error, $RangeError = $util.global.RangeError;

// Exported root namespace
var $root = $protobuf.roots["default"] || ($protobuf.roots["default"] = {});

$root.sylvia_iot = (function() {

    /**
     * Namespace sylvia_iot.
     * @exports sylvia_iot
     * @namespace
     */
    var sylvia_iot = {};

    sylvia_iot.sdk = (function() {

        /**
         * Namespace sdk.
         * @memberof sylvia_iot
         * @namespace
         */
        var sdk = {};

        sdk.v1 = (function() {

            /**
             * Namespace v1.
             * @memberof sylvia_iot.sdk
             * @namespace
             */
            var v1 = {};

            v1.ApplicationUlData = (function() {

                /**
                 * Properties of an ApplicationUlData.
                 * @typedef {Object} sylvia_iot.sdk.v1.ApplicationUlData.$Properties
                 * @property {string|null} [dataId] ApplicationUlData dataId
                 * @property {number|Long|null} [time] ApplicationUlData time
                 * @property {number|Long|null} [pub] ApplicationUlData pub
                 * @property {string|null} [deviceId] ApplicationUlData deviceId
                 * @property {string|null} [networkId] ApplicationUlData networkId
                 * @property {string|null} [networkCode] ApplicationUlData networkCode
                 * @property {string|null} [networkAddr] ApplicationUlData networkAddr
                 * @property {boolean|null} [isPublic] ApplicationUlData isPublic
                 * @property {string|null} [profile] ApplicationUlData profile
                 * @property {Uint8Array|null} [data] ApplicationUlData data
                 * @property {Uint8Array|null} [extension] ApplicationUlData extension
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of an ApplicationUlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface IApplicationUlData
                 * @augments sylvia_iot.sdk.v1.ApplicationUlData.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.ApplicationUlData.$Properties instead.
                 */

                /**
                 * Shape of an ApplicationUlData.
                 * @typedef {sylvia_iot.sdk.v1.ApplicationUlData.$Properties} sylvia_iot.sdk.v1.ApplicationUlData.$Shape
                 */

                /**
                 * Constructs a new ApplicationUlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents an ApplicationUlData.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.ApplicationUlData.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var ApplicationUlData = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * ApplicationUlData dataId.
                 * @member {string} dataId
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.dataId = "";

                /**
                 * ApplicationUlData time.
                 * @member {number|Long} time
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.time = $util.Long ? $util.Long.fromBits(0,0,false) : 0;

                /**
                 * ApplicationUlData pub.
                 * @member {number|Long} pub
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.pub = $util.Long ? $util.Long.fromBits(0,0,false) : 0;

                /**
                 * ApplicationUlData deviceId.
                 * @member {string} deviceId
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.deviceId = "";

                /**
                 * ApplicationUlData networkId.
                 * @member {string} networkId
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.networkId = "";

                /**
                 * ApplicationUlData networkCode.
                 * @member {string} networkCode
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.networkCode = "";

                /**
                 * ApplicationUlData networkAddr.
                 * @member {string} networkAddr
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.networkAddr = "";

                /**
                 * ApplicationUlData isPublic.
                 * @member {boolean} isPublic
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.isPublic = false;

                /**
                 * ApplicationUlData profile.
                 * @member {string} profile
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.profile = "";

                /**
                 * ApplicationUlData data.
                 * @member {Uint8Array} data
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.data = $util.newBuffer([]);

                /**
                 * ApplicationUlData extension.
                 * @member {Uint8Array|null|undefined} extension
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @instance
                 */
                ApplicationUlData.prototype.extension = null;

                // OneOf field names bound to virtual getters and setters
                var $oneOfFields;

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationUlData.prototype, "_extension", {
                    get: $util.oneOfGetter($oneOfFields = ["extension"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                /**
                 * Creates a new ApplicationUlData instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.ApplicationUlData.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.ApplicationUlData} ApplicationUlData instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.ApplicationUlData.$Shape): sylvia_iot.sdk.v1.ApplicationUlData & sylvia_iot.sdk.v1.ApplicationUlData.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.ApplicationUlData.$Properties): sylvia_iot.sdk.v1.ApplicationUlData;
                 * }}
                 */
                ApplicationUlData.create = function(properties) {
                    return new ApplicationUlData(properties);
                };

                /**
                 * Encodes the specified ApplicationUlData message. Does not implicitly {@link sylvia_iot.sdk.v1.ApplicationUlData.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.ApplicationUlData.$Properties} message ApplicationUlData message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                ApplicationUlData.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.dataId != null && $Object.hasOwnProperty.call(message, "dataId") && message.dataId !== "")
                        writer.uint32(/* id 1, wireType 2 =*/10).string(message.dataId);
                    if (message.time != null && $Object.hasOwnProperty.call(message, "time") && (typeof message.time === "object" ? message.time.low || message.time.high : message.time !== 0))
                        writer.uint32(/* id 2, wireType 0 =*/16).int64(message.time);
                    if (message.pub != null && $Object.hasOwnProperty.call(message, "pub") && (typeof message.pub === "object" ? message.pub.low || message.pub.high : message.pub !== 0))
                        writer.uint32(/* id 3, wireType 0 =*/24).int64(message.pub);
                    if (message.deviceId != null && $Object.hasOwnProperty.call(message, "deviceId") && message.deviceId !== "")
                        writer.uint32(/* id 4, wireType 2 =*/34).string(message.deviceId);
                    if (message.networkId != null && $Object.hasOwnProperty.call(message, "networkId") && message.networkId !== "")
                        writer.uint32(/* id 5, wireType 2 =*/42).string(message.networkId);
                    if (message.networkCode != null && $Object.hasOwnProperty.call(message, "networkCode") && message.networkCode !== "")
                        writer.uint32(/* id 6, wireType 2 =*/50).string(message.networkCode);
                    if (message.networkAddr != null && $Object.hasOwnProperty.call(message, "networkAddr") && message.networkAddr !== "")
                        writer.uint32(/* id 7, wireType 2 =*/58).string(message.networkAddr);
                    if (message.isPublic != null && $Object.hasOwnProperty.call(message, "isPublic") && message.isPublic !== false)
                        writer.uint32(/* id 8, wireType 0 =*/64).bool(message.isPublic);
                    if (message.profile != null && $Object.hasOwnProperty.call(message, "profile") && message.profile !== "")
                        writer.uint32(/* id 9, wireType 2 =*/74).string(message.profile);
                    if (message.data != null && $Object.hasOwnProperty.call(message, "data") && message.data.length)
                        writer.uint32(/* id 10, wireType 2 =*/82).bytes(message.data);
                    if (message.extension != null && $Object.hasOwnProperty.call(message, "extension"))
                        writer.uint32(/* id 11, wireType 2 =*/90).bytes(message.extension);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes an ApplicationUlData message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.ApplicationUlData
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.ApplicationUlData & sylvia_iot.sdk.v1.ApplicationUlData.$Shape} ApplicationUlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                ApplicationUlData.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.ApplicationUlData();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.dataId = value;
                                else
                                    delete message.dataId;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 0)
                                    break;
                                if (typeof (value = reader.int64()) === "object" ? value.low || value.high : value !== 0)
                                    message.time = value;
                                else
                                    delete message.time;
                                continue;
                            }
                        case 3: {
                                if (wireType !== 0)
                                    break;
                                if (typeof (value = reader.int64()) === "object" ? value.low || value.high : value !== 0)
                                    message.pub = value;
                                else
                                    delete message.pub;
                                continue;
                            }
                        case 4: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.deviceId = value;
                                else
                                    delete message.deviceId;
                                continue;
                            }
                        case 5: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.networkId = value;
                                else
                                    delete message.networkId;
                                continue;
                            }
                        case 6: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.networkCode = value;
                                else
                                    delete message.networkCode;
                                continue;
                            }
                        case 7: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.networkAddr = value;
                                else
                                    delete message.networkAddr;
                                continue;
                            }
                        case 8: {
                                if (wireType !== 0)
                                    break;
                                if (value = reader.bool())
                                    message.isPublic = value;
                                else
                                    delete message.isPublic;
                                continue;
                            }
                        case 9: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.profile = value;
                                else
                                    delete message.profile;
                                continue;
                            }
                        case 10: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.bytes()).length)
                                    message.data = value;
                                else
                                    delete message.data;
                                continue;
                            }
                        case 11: {
                                if (wireType !== 2)
                                    break;
                                message.extension = reader.bytes();
                                message._extension = "extension";
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return ApplicationUlData;
            })();

            v1.ApplicationDlData = (function() {

                /**
                 * Properties of an ApplicationDlData.
                 * @typedef {Object} sylvia_iot.sdk.v1.ApplicationDlData.$Properties
                 * @property {string|null} [correlationId] ApplicationDlData correlationId
                 * @property {string|null} [deviceId] ApplicationDlData deviceId
                 * @property {string|null} [networkCode] ApplicationDlData networkCode
                 * @property {string|null} [networkAddr] ApplicationDlData networkAddr
                 * @property {Uint8Array|null} [data] ApplicationDlData data
                 * @property {Uint8Array|null} [extension] ApplicationDlData extension
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of an ApplicationDlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface IApplicationDlData
                 * @augments sylvia_iot.sdk.v1.ApplicationDlData.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.ApplicationDlData.$Properties instead.
                 */

                /**
                 * Shape of an ApplicationDlData.
                 * @typedef {sylvia_iot.sdk.v1.ApplicationDlData.$Properties} sylvia_iot.sdk.v1.ApplicationDlData.$Shape
                 */

                /**
                 * Constructs a new ApplicationDlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents an ApplicationDlData.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.ApplicationDlData.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var ApplicationDlData = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * ApplicationDlData correlationId.
                 * @member {string} correlationId
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @instance
                 */
                ApplicationDlData.prototype.correlationId = "";

                /**
                 * ApplicationDlData deviceId.
                 * @member {string|null|undefined} deviceId
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @instance
                 */
                ApplicationDlData.prototype.deviceId = null;

                /**
                 * ApplicationDlData networkCode.
                 * @member {string|null|undefined} networkCode
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @instance
                 */
                ApplicationDlData.prototype.networkCode = null;

                /**
                 * ApplicationDlData networkAddr.
                 * @member {string|null|undefined} networkAddr
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @instance
                 */
                ApplicationDlData.prototype.networkAddr = null;

                /**
                 * ApplicationDlData data.
                 * @member {Uint8Array} data
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @instance
                 */
                ApplicationDlData.prototype.data = $util.newBuffer([]);

                /**
                 * ApplicationDlData extension.
                 * @member {Uint8Array|null|undefined} extension
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @instance
                 */
                ApplicationDlData.prototype.extension = null;

                // OneOf field names bound to virtual getters and setters
                var $oneOfFields;

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationDlData.prototype, "_deviceId", {
                    get: $util.oneOfGetter($oneOfFields = ["deviceId"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationDlData.prototype, "_networkCode", {
                    get: $util.oneOfGetter($oneOfFields = ["networkCode"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationDlData.prototype, "_networkAddr", {
                    get: $util.oneOfGetter($oneOfFields = ["networkAddr"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationDlData.prototype, "_extension", {
                    get: $util.oneOfGetter($oneOfFields = ["extension"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                /**
                 * Creates a new ApplicationDlData instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.ApplicationDlData.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.ApplicationDlData} ApplicationDlData instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.ApplicationDlData.$Shape): sylvia_iot.sdk.v1.ApplicationDlData & sylvia_iot.sdk.v1.ApplicationDlData.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.ApplicationDlData.$Properties): sylvia_iot.sdk.v1.ApplicationDlData;
                 * }}
                 */
                ApplicationDlData.create = function(properties) {
                    return new ApplicationDlData(properties);
                };

                /**
                 * Encodes the specified ApplicationDlData message. Does not implicitly {@link sylvia_iot.sdk.v1.ApplicationDlData.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.ApplicationDlData.$Properties} message ApplicationDlData message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                ApplicationDlData.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.correlationId != null && $Object.hasOwnProperty.call(message, "correlationId") && message.correlationId !== "")
                        writer.uint32(/* id 1, wireType 2 =*/10).string(message.correlationId);
                    if (message.deviceId != null && $Object.hasOwnProperty.call(message, "deviceId"))
                        writer.uint32(/* id 2, wireType 2 =*/18).string(message.deviceId);
                    if (message.networkCode != null && $Object.hasOwnProperty.call(message, "networkCode"))
                        writer.uint32(/* id 3, wireType 2 =*/26).string(message.networkCode);
                    if (message.networkAddr != null && $Object.hasOwnProperty.call(message, "networkAddr"))
                        writer.uint32(/* id 4, wireType 2 =*/34).string(message.networkAddr);
                    if (message.data != null && $Object.hasOwnProperty.call(message, "data") && message.data.length)
                        writer.uint32(/* id 5, wireType 2 =*/42).bytes(message.data);
                    if (message.extension != null && $Object.hasOwnProperty.call(message, "extension"))
                        writer.uint32(/* id 6, wireType 2 =*/50).bytes(message.extension);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes an ApplicationDlData message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlData
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.ApplicationDlData & sylvia_iot.sdk.v1.ApplicationDlData.$Shape} ApplicationDlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                ApplicationDlData.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.ApplicationDlData();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.correlationId = value;
                                else
                                    delete message.correlationId;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 2)
                                    break;
                                message.deviceId = reader.stringVerify();
                                message._deviceId = "deviceId";
                                continue;
                            }
                        case 3: {
                                if (wireType !== 2)
                                    break;
                                message.networkCode = reader.stringVerify();
                                message._networkCode = "networkCode";
                                continue;
                            }
                        case 4: {
                                if (wireType !== 2)
                                    break;
                                message.networkAddr = reader.stringVerify();
                                message._networkAddr = "networkAddr";
                                continue;
                            }
                        case 5: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.bytes()).length)
                                    message.data = value;
                                else
                                    delete message.data;
                                continue;
                            }
                        case 6: {
                                if (wireType !== 2)
                                    break;
                                message.extension = reader.bytes();
                                message._extension = "extension";
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return ApplicationDlData;
            })();

            v1.ApplicationDlDataResp = (function() {

                /**
                 * Properties of an ApplicationDlDataResp.
                 * @typedef {Object} sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties
                 * @property {string|null} [correlationId] ApplicationDlDataResp correlationId
                 * @property {string|null} [dataId] ApplicationDlDataResp dataId
                 * @property {string|null} [error] ApplicationDlDataResp error
                 * @property {string|null} [message] ApplicationDlDataResp message
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of an ApplicationDlDataResp.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface IApplicationDlDataResp
                 * @augments sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties instead.
                 */

                /**
                 * Shape of an ApplicationDlDataResp.
                 * @typedef {sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties} sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape
                 */

                /**
                 * Constructs a new ApplicationDlDataResp.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents an ApplicationDlDataResp.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var ApplicationDlDataResp = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * ApplicationDlDataResp correlationId.
                 * @member {string} correlationId
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlDataResp
                 * @instance
                 */
                ApplicationDlDataResp.prototype.correlationId = "";

                /**
                 * ApplicationDlDataResp dataId.
                 * @member {string|null|undefined} dataId
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlDataResp
                 * @instance
                 */
                ApplicationDlDataResp.prototype.dataId = null;

                /**
                 * ApplicationDlDataResp error.
                 * @member {string|null|undefined} error
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlDataResp
                 * @instance
                 */
                ApplicationDlDataResp.prototype.error = null;

                /**
                 * ApplicationDlDataResp message.
                 * @member {string|null|undefined} message
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlDataResp
                 * @instance
                 */
                ApplicationDlDataResp.prototype.message = null;

                // OneOf field names bound to virtual getters and setters
                var $oneOfFields;

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationDlDataResp.prototype, "_dataId", {
                    get: $util.oneOfGetter($oneOfFields = ["dataId"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationDlDataResp.prototype, "_error", {
                    get: $util.oneOfGetter($oneOfFields = ["error"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(ApplicationDlDataResp.prototype, "_message", {
                    get: $util.oneOfGetter($oneOfFields = ["message"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                /**
                 * Creates a new ApplicationDlDataResp instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlDataResp
                 * @static
                 * @param {sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.ApplicationDlDataResp} ApplicationDlDataResp instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape): sylvia_iot.sdk.v1.ApplicationDlDataResp & sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties): sylvia_iot.sdk.v1.ApplicationDlDataResp;
                 * }}
                 */
                ApplicationDlDataResp.create = function(properties) {
                    return new ApplicationDlDataResp(properties);
                };

                /**
                 * Encodes the specified ApplicationDlDataResp message. Does not implicitly {@link sylvia_iot.sdk.v1.ApplicationDlDataResp.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlDataResp
                 * @static
                 * @param {sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties} message ApplicationDlDataResp message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                ApplicationDlDataResp.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.correlationId != null && $Object.hasOwnProperty.call(message, "correlationId") && message.correlationId !== "")
                        writer.uint32(/* id 1, wireType 2 =*/10).string(message.correlationId);
                    if (message.dataId != null && $Object.hasOwnProperty.call(message, "dataId"))
                        writer.uint32(/* id 2, wireType 2 =*/18).string(message.dataId);
                    if (message.error != null && $Object.hasOwnProperty.call(message, "error"))
                        writer.uint32(/* id 3, wireType 2 =*/26).string(message.error);
                    if (message.message != null && $Object.hasOwnProperty.call(message, "message"))
                        writer.uint32(/* id 4, wireType 2 =*/34).string(message.message);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes an ApplicationDlDataResp message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.ApplicationDlDataResp
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.ApplicationDlDataResp & sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape} ApplicationDlDataResp
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                ApplicationDlDataResp.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.ApplicationDlDataResp();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.correlationId = value;
                                else
                                    delete message.correlationId;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 2)
                                    break;
                                message.dataId = reader.stringVerify();
                                message._dataId = "dataId";
                                continue;
                            }
                        case 3: {
                                if (wireType !== 2)
                                    break;
                                message.error = reader.stringVerify();
                                message._error = "error";
                                continue;
                            }
                        case 4: {
                                if (wireType !== 2)
                                    break;
                                message.message = reader.stringVerify();
                                message._message = "message";
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return ApplicationDlDataResp;
            })();

            v1.DlDataResult = (function() {

                /**
                 * Properties of a DlDataResult.
                 * @typedef {Object} sylvia_iot.sdk.v1.DlDataResult.$Properties
                 * @property {string|null} [dataId] DlDataResult dataId
                 * @property {number|null} [status] DlDataResult status
                 * @property {string|null} [message] DlDataResult message
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of a DlDataResult.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface IDlDataResult
                 * @augments sylvia_iot.sdk.v1.DlDataResult.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.DlDataResult.$Properties instead.
                 */

                /**
                 * Shape of a DlDataResult.
                 * @typedef {sylvia_iot.sdk.v1.DlDataResult.$Properties} sylvia_iot.sdk.v1.DlDataResult.$Shape
                 */

                /**
                 * Constructs a new DlDataResult.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents a DlDataResult.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.DlDataResult.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var DlDataResult = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * DlDataResult dataId.
                 * @member {string} dataId
                 * @memberof sylvia_iot.sdk.v1.DlDataResult
                 * @instance
                 */
                DlDataResult.prototype.dataId = "";

                /**
                 * DlDataResult status.
                 * @member {number} status
                 * @memberof sylvia_iot.sdk.v1.DlDataResult
                 * @instance
                 */
                DlDataResult.prototype.status = 0;

                /**
                 * DlDataResult message.
                 * @member {string|null|undefined} message
                 * @memberof sylvia_iot.sdk.v1.DlDataResult
                 * @instance
                 */
                DlDataResult.prototype.message = null;

                // OneOf field names bound to virtual getters and setters
                var $oneOfFields;

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(DlDataResult.prototype, "_message", {
                    get: $util.oneOfGetter($oneOfFields = ["message"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                /**
                 * Creates a new DlDataResult instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.DlDataResult
                 * @static
                 * @param {sylvia_iot.sdk.v1.DlDataResult.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.DlDataResult} DlDataResult instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.DlDataResult.$Shape): sylvia_iot.sdk.v1.DlDataResult & sylvia_iot.sdk.v1.DlDataResult.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.DlDataResult.$Properties): sylvia_iot.sdk.v1.DlDataResult;
                 * }}
                 */
                DlDataResult.create = function(properties) {
                    return new DlDataResult(properties);
                };

                /**
                 * Encodes the specified DlDataResult message. Does not implicitly {@link sylvia_iot.sdk.v1.DlDataResult.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.DlDataResult
                 * @static
                 * @param {sylvia_iot.sdk.v1.DlDataResult.$Properties} message DlDataResult message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                DlDataResult.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.dataId != null && $Object.hasOwnProperty.call(message, "dataId") && message.dataId !== "")
                        writer.uint32(/* id 1, wireType 2 =*/10).string(message.dataId);
                    if (message.status != null && $Object.hasOwnProperty.call(message, "status") && message.status !== 0)
                        writer.uint32(/* id 2, wireType 0 =*/16).sint32(message.status);
                    if (message.message != null && $Object.hasOwnProperty.call(message, "message"))
                        writer.uint32(/* id 3, wireType 2 =*/26).string(message.message);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes a DlDataResult message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.DlDataResult
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.DlDataResult & sylvia_iot.sdk.v1.DlDataResult.$Shape} DlDataResult
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                DlDataResult.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.DlDataResult();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.dataId = value;
                                else
                                    delete message.dataId;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 0)
                                    break;
                                if (value = reader.sint32())
                                    message.status = value;
                                else
                                    delete message.status;
                                continue;
                            }
                        case 3: {
                                if (wireType !== 2)
                                    break;
                                message.message = reader.stringVerify();
                                message._message = "message";
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return DlDataResult;
            })();

            v1.NetworkUlData = (function() {

                /**
                 * Properties of a NetworkUlData.
                 * @typedef {Object} sylvia_iot.sdk.v1.NetworkUlData.$Properties
                 * @property {number|Long|null} [time] NetworkUlData time
                 * @property {string|null} [networkAddr] NetworkUlData networkAddr
                 * @property {Uint8Array|null} [data] NetworkUlData data
                 * @property {Uint8Array|null} [extension] NetworkUlData extension
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of a NetworkUlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface INetworkUlData
                 * @augments sylvia_iot.sdk.v1.NetworkUlData.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.NetworkUlData.$Properties instead.
                 */

                /**
                 * Shape of a NetworkUlData.
                 * @typedef {sylvia_iot.sdk.v1.NetworkUlData.$Properties} sylvia_iot.sdk.v1.NetworkUlData.$Shape
                 */

                /**
                 * Constructs a new NetworkUlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents a NetworkUlData.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.NetworkUlData.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var NetworkUlData = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * NetworkUlData time.
                 * @member {number|Long} time
                 * @memberof sylvia_iot.sdk.v1.NetworkUlData
                 * @instance
                 */
                NetworkUlData.prototype.time = $util.Long ? $util.Long.fromBits(0,0,false) : 0;

                /**
                 * NetworkUlData networkAddr.
                 * @member {string} networkAddr
                 * @memberof sylvia_iot.sdk.v1.NetworkUlData
                 * @instance
                 */
                NetworkUlData.prototype.networkAddr = "";

                /**
                 * NetworkUlData data.
                 * @member {Uint8Array} data
                 * @memberof sylvia_iot.sdk.v1.NetworkUlData
                 * @instance
                 */
                NetworkUlData.prototype.data = $util.newBuffer([]);

                /**
                 * NetworkUlData extension.
                 * @member {Uint8Array|null|undefined} extension
                 * @memberof sylvia_iot.sdk.v1.NetworkUlData
                 * @instance
                 */
                NetworkUlData.prototype.extension = null;

                // OneOf field names bound to virtual getters and setters
                var $oneOfFields;

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(NetworkUlData.prototype, "_extension", {
                    get: $util.oneOfGetter($oneOfFields = ["extension"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                /**
                 * Creates a new NetworkUlData instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.NetworkUlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkUlData.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.NetworkUlData} NetworkUlData instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.NetworkUlData.$Shape): sylvia_iot.sdk.v1.NetworkUlData & sylvia_iot.sdk.v1.NetworkUlData.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.NetworkUlData.$Properties): sylvia_iot.sdk.v1.NetworkUlData;
                 * }}
                 */
                NetworkUlData.create = function(properties) {
                    return new NetworkUlData(properties);
                };

                /**
                 * Encodes the specified NetworkUlData message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkUlData.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.NetworkUlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkUlData.$Properties} message NetworkUlData message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                NetworkUlData.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.time != null && $Object.hasOwnProperty.call(message, "time") && (typeof message.time === "object" ? message.time.low || message.time.high : message.time !== 0))
                        writer.uint32(/* id 1, wireType 0 =*/8).int64(message.time);
                    if (message.networkAddr != null && $Object.hasOwnProperty.call(message, "networkAddr") && message.networkAddr !== "")
                        writer.uint32(/* id 2, wireType 2 =*/18).string(message.networkAddr);
                    if (message.data != null && $Object.hasOwnProperty.call(message, "data") && message.data.length)
                        writer.uint32(/* id 3, wireType 2 =*/26).bytes(message.data);
                    if (message.extension != null && $Object.hasOwnProperty.call(message, "extension"))
                        writer.uint32(/* id 4, wireType 2 =*/34).bytes(message.extension);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes a NetworkUlData message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.NetworkUlData
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkUlData & sylvia_iot.sdk.v1.NetworkUlData.$Shape} NetworkUlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                NetworkUlData.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.NetworkUlData();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 0)
                                    break;
                                if (typeof (value = reader.int64()) === "object" ? value.low || value.high : value !== 0)
                                    message.time = value;
                                else
                                    delete message.time;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.networkAddr = value;
                                else
                                    delete message.networkAddr;
                                continue;
                            }
                        case 3: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.bytes()).length)
                                    message.data = value;
                                else
                                    delete message.data;
                                continue;
                            }
                        case 4: {
                                if (wireType !== 2)
                                    break;
                                message.extension = reader.bytes();
                                message._extension = "extension";
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return NetworkUlData;
            })();

            v1.NetworkDlData = (function() {

                /**
                 * Properties of a NetworkDlData.
                 * @typedef {Object} sylvia_iot.sdk.v1.NetworkDlData.$Properties
                 * @property {string|null} [dataId] NetworkDlData dataId
                 * @property {number|Long|null} [pub] NetworkDlData pub
                 * @property {number|Long|null} [expiresIn] NetworkDlData expiresIn
                 * @property {string|null} [networkAddr] NetworkDlData networkAddr
                 * @property {Uint8Array|null} [data] NetworkDlData data
                 * @property {Uint8Array|null} [extension] NetworkDlData extension
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of a NetworkDlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface INetworkDlData
                 * @augments sylvia_iot.sdk.v1.NetworkDlData.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.NetworkDlData.$Properties instead.
                 */

                /**
                 * Shape of a NetworkDlData.
                 * @typedef {sylvia_iot.sdk.v1.NetworkDlData.$Properties} sylvia_iot.sdk.v1.NetworkDlData.$Shape
                 */

                /**
                 * Constructs a new NetworkDlData.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents a NetworkDlData.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.NetworkDlData.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var NetworkDlData = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * NetworkDlData dataId.
                 * @member {string} dataId
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @instance
                 */
                NetworkDlData.prototype.dataId = "";

                /**
                 * NetworkDlData pub.
                 * @member {number|Long} pub
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @instance
                 */
                NetworkDlData.prototype.pub = $util.Long ? $util.Long.fromBits(0,0,false) : 0;

                /**
                 * NetworkDlData expiresIn.
                 * @member {number|Long} expiresIn
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @instance
                 */
                NetworkDlData.prototype.expiresIn = $util.Long ? $util.Long.fromBits(0,0,false) : 0;

                /**
                 * NetworkDlData networkAddr.
                 * @member {string} networkAddr
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @instance
                 */
                NetworkDlData.prototype.networkAddr = "";

                /**
                 * NetworkDlData data.
                 * @member {Uint8Array} data
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @instance
                 */
                NetworkDlData.prototype.data = $util.newBuffer([]);

                /**
                 * NetworkDlData extension.
                 * @member {Uint8Array|null|undefined} extension
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @instance
                 */
                NetworkDlData.prototype.extension = null;

                // OneOf field names bound to virtual getters and setters
                var $oneOfFields;

                // Virtual OneOf for proto3 optional field
                $Object.defineProperty(NetworkDlData.prototype, "_extension", {
                    get: $util.oneOfGetter($oneOfFields = ["extension"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                /**
                 * Creates a new NetworkDlData instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkDlData.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.NetworkDlData} NetworkDlData instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.NetworkDlData.$Shape): sylvia_iot.sdk.v1.NetworkDlData & sylvia_iot.sdk.v1.NetworkDlData.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.NetworkDlData.$Properties): sylvia_iot.sdk.v1.NetworkDlData;
                 * }}
                 */
                NetworkDlData.create = function(properties) {
                    return new NetworkDlData(properties);
                };

                /**
                 * Encodes the specified NetworkDlData message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkDlData.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkDlData.$Properties} message NetworkDlData message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                NetworkDlData.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.dataId != null && $Object.hasOwnProperty.call(message, "dataId") && message.dataId !== "")
                        writer.uint32(/* id 1, wireType 2 =*/10).string(message.dataId);
                    if (message.pub != null && $Object.hasOwnProperty.call(message, "pub") && (typeof message.pub === "object" ? message.pub.low || message.pub.high : message.pub !== 0))
                        writer.uint32(/* id 2, wireType 0 =*/16).int64(message.pub);
                    if (message.expiresIn != null && $Object.hasOwnProperty.call(message, "expiresIn") && (typeof message.expiresIn === "object" ? message.expiresIn.low || message.expiresIn.high : message.expiresIn !== 0))
                        writer.uint32(/* id 3, wireType 0 =*/24).int64(message.expiresIn);
                    if (message.networkAddr != null && $Object.hasOwnProperty.call(message, "networkAddr") && message.networkAddr !== "")
                        writer.uint32(/* id 4, wireType 2 =*/34).string(message.networkAddr);
                    if (message.data != null && $Object.hasOwnProperty.call(message, "data") && message.data.length)
                        writer.uint32(/* id 5, wireType 2 =*/42).bytes(message.data);
                    if (message.extension != null && $Object.hasOwnProperty.call(message, "extension"))
                        writer.uint32(/* id 6, wireType 2 =*/50).bytes(message.extension);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes a NetworkDlData message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.NetworkDlData
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkDlData & sylvia_iot.sdk.v1.NetworkDlData.$Shape} NetworkDlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                NetworkDlData.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.NetworkDlData();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.dataId = value;
                                else
                                    delete message.dataId;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 0)
                                    break;
                                if (typeof (value = reader.int64()) === "object" ? value.low || value.high : value !== 0)
                                    message.pub = value;
                                else
                                    delete message.pub;
                                continue;
                            }
                        case 3: {
                                if (wireType !== 0)
                                    break;
                                if (typeof (value = reader.int64()) === "object" ? value.low || value.high : value !== 0)
                                    message.expiresIn = value;
                                else
                                    delete message.expiresIn;
                                continue;
                            }
                        case 4: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.networkAddr = value;
                                else
                                    delete message.networkAddr;
                                continue;
                            }
                        case 5: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.bytes()).length)
                                    message.data = value;
                                else
                                    delete message.data;
                                continue;
                            }
                        case 6: {
                                if (wireType !== 2)
                                    break;
                                message.extension = reader.bytes();
                                message._extension = "extension";
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return NetworkDlData;
            })();

            v1.NetworkCtrl = (function() {

                /**
                 * Properties of a NetworkCtrl.
                 * @typedef {Object} sylvia_iot.sdk.v1.NetworkCtrl.$Properties
                 * @property {number|Long|null} [time] NetworkCtrl time
                 * @property {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null} [addDevice] NetworkCtrl addDevice
                 * @property {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null} [addDeviceBulk] NetworkCtrl addDeviceBulk
                 * @property {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null} [addDeviceRange] NetworkCtrl addDeviceRange
                 * @property {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null} [delDevice] NetworkCtrl delDevice
                 * @property {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null} [delDeviceBulk] NetworkCtrl delDeviceBulk
                 * @property {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null} [delDeviceRange] NetworkCtrl delDeviceRange
                 * @property {"addDevice"|"addDeviceBulk"|"addDeviceRange"|"delDevice"|"delDeviceBulk"|"delDeviceRange"} [operation] NetworkCtrl operation
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of a NetworkCtrl.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface INetworkCtrl
                 * @augments sylvia_iot.sdk.v1.NetworkCtrl.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrl.$Properties instead.
                 */

                /**
                 * Narrowed shape of a NetworkCtrl.
                 * @typedef {{
                 *   time?: number|Long|null;
                 *   addDevice?: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape|null;
                 *   addDeviceBulk?: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape|null;
                 *   addDeviceRange?: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape|null;
                 *   delDevice?: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape|null;
                 *   delDeviceBulk?: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape|null;
                 *   delDeviceRange?: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape|null;
                 *   $unknowns?: Array.<Uint8Array>;
                 * } & (
                 *   ({ operation?: undefined; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "addDevice"; addDevice: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "addDeviceBulk"; addDevice?: null; addDeviceBulk: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "addDeviceRange"; addDevice?: null; addDeviceBulk?: null; addDeviceRange: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "delDevice"; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "delDeviceBulk"; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape; delDeviceRange?: null }|{ operation?: "delDeviceRange"; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape })
                 * )} sylvia_iot.sdk.v1.NetworkCtrl.$Shape
                 */

                /**
                 * Constructs a new NetworkCtrl.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents a NetworkCtrl.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.NetworkCtrl.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var NetworkCtrl = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * NetworkCtrl time.
                 * @member {number|Long} time
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                NetworkCtrl.prototype.time = $util.Long ? $util.Long.fromBits(0,0,false) : 0;

                /**
                 * NetworkCtrl addDevice.
                 * @member {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null|undefined} addDevice
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                NetworkCtrl.prototype.addDevice = null;

                /**
                 * NetworkCtrl addDeviceBulk.
                 * @member {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null|undefined} addDeviceBulk
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                NetworkCtrl.prototype.addDeviceBulk = null;

                /**
                 * NetworkCtrl addDeviceRange.
                 * @member {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null|undefined} addDeviceRange
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                NetworkCtrl.prototype.addDeviceRange = null;

                /**
                 * NetworkCtrl delDevice.
                 * @member {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null|undefined} delDevice
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                NetworkCtrl.prototype.delDevice = null;

                /**
                 * NetworkCtrl delDeviceBulk.
                 * @member {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null|undefined} delDeviceBulk
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                NetworkCtrl.prototype.delDeviceBulk = null;

                /**
                 * NetworkCtrl delDeviceRange.
                 * @member {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null|undefined} delDeviceRange
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                NetworkCtrl.prototype.delDeviceRange = null;

                // OneOf field names bound to virtual getters and setters
                var $oneOfFields;

                /**
                 * NetworkCtrl operation.
                 * @member {"addDevice"|"addDeviceBulk"|"addDeviceRange"|"delDevice"|"delDeviceBulk"|"delDeviceRange"|undefined} operation
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @instance
                 */
                $Object.defineProperty(NetworkCtrl.prototype, "operation", {
                    get: $util.oneOfGetter($oneOfFields = ["addDevice", "addDeviceBulk", "addDeviceRange", "delDevice", "delDeviceBulk", "delDeviceRange"]),
                    set: $util.oneOfSetter($oneOfFields)
                });

                /**
                 * Creates a new NetworkCtrl instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrl.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrl} NetworkCtrl instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.NetworkCtrl.$Shape): sylvia_iot.sdk.v1.NetworkCtrl & sylvia_iot.sdk.v1.NetworkCtrl.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.NetworkCtrl.$Properties): sylvia_iot.sdk.v1.NetworkCtrl;
                 * }}
                 */
                NetworkCtrl.create = function(properties) {
                    return new NetworkCtrl(properties);
                };

                /**
                 * Encodes the specified NetworkCtrl message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrl.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrl.$Properties} message NetworkCtrl message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                NetworkCtrl.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.time != null && $Object.hasOwnProperty.call(message, "time") && (typeof message.time === "object" ? message.time.low || message.time.high : message.time !== 0))
                        writer.uint32(/* id 1, wireType 0 =*/8).int64(message.time);
                    if (message.addDevice != null && $Object.hasOwnProperty.call(message, "addDevice"))
                        $root.sylvia_iot.sdk.v1.NetworkCtrlAddr.encode(message.addDevice, writer.uint32(/* id 2, wireType 2 =*/18).fork(), _depth + 1).ldelim();
                    if (message.addDeviceBulk != null && $Object.hasOwnProperty.call(message, "addDeviceBulk"))
                        $root.sylvia_iot.sdk.v1.NetworkCtrlAddrs.encode(message.addDeviceBulk, writer.uint32(/* id 3, wireType 2 =*/26).fork(), _depth + 1).ldelim();
                    if (message.addDeviceRange != null && $Object.hasOwnProperty.call(message, "addDeviceRange"))
                        $root.sylvia_iot.sdk.v1.NetworkCtrlAddrRange.encode(message.addDeviceRange, writer.uint32(/* id 4, wireType 2 =*/34).fork(), _depth + 1).ldelim();
                    if (message.delDevice != null && $Object.hasOwnProperty.call(message, "delDevice"))
                        $root.sylvia_iot.sdk.v1.NetworkCtrlAddr.encode(message.delDevice, writer.uint32(/* id 5, wireType 2 =*/42).fork(), _depth + 1).ldelim();
                    if (message.delDeviceBulk != null && $Object.hasOwnProperty.call(message, "delDeviceBulk"))
                        $root.sylvia_iot.sdk.v1.NetworkCtrlAddrs.encode(message.delDeviceBulk, writer.uint32(/* id 6, wireType 2 =*/50).fork(), _depth + 1).ldelim();
                    if (message.delDeviceRange != null && $Object.hasOwnProperty.call(message, "delDeviceRange"))
                        $root.sylvia_iot.sdk.v1.NetworkCtrlAddrRange.encode(message.delDeviceRange, writer.uint32(/* id 7, wireType 2 =*/58).fork(), _depth + 1).ldelim();
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes a NetworkCtrl message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrl
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrl & sylvia_iot.sdk.v1.NetworkCtrl.$Shape} NetworkCtrl
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                NetworkCtrl.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.NetworkCtrl();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 0)
                                    break;
                                if (typeof (value = reader.int64()) === "object" ? value.low || value.high : value !== 0)
                                    message.time = value;
                                else
                                    delete message.time;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 2)
                                    break;
                                message.addDevice = $root.sylvia_iot.sdk.v1.NetworkCtrlAddr.decode(reader, reader.size(), $undefined, _depth + 1, message.addDevice);
                                message.operation = "addDevice";
                                continue;
                            }
                        case 3: {
                                if (wireType !== 2)
                                    break;
                                message.addDeviceBulk = $root.sylvia_iot.sdk.v1.NetworkCtrlAddrs.decode(reader, reader.size(), $undefined, _depth + 1, message.addDeviceBulk);
                                message.operation = "addDeviceBulk";
                                continue;
                            }
                        case 4: {
                                if (wireType !== 2)
                                    break;
                                message.addDeviceRange = $root.sylvia_iot.sdk.v1.NetworkCtrlAddrRange.decode(reader, reader.size(), $undefined, _depth + 1, message.addDeviceRange);
                                message.operation = "addDeviceRange";
                                continue;
                            }
                        case 5: {
                                if (wireType !== 2)
                                    break;
                                message.delDevice = $root.sylvia_iot.sdk.v1.NetworkCtrlAddr.decode(reader, reader.size(), $undefined, _depth + 1, message.delDevice);
                                message.operation = "delDevice";
                                continue;
                            }
                        case 6: {
                                if (wireType !== 2)
                                    break;
                                message.delDeviceBulk = $root.sylvia_iot.sdk.v1.NetworkCtrlAddrs.decode(reader, reader.size(), $undefined, _depth + 1, message.delDeviceBulk);
                                message.operation = "delDeviceBulk";
                                continue;
                            }
                        case 7: {
                                if (wireType !== 2)
                                    break;
                                message.delDeviceRange = $root.sylvia_iot.sdk.v1.NetworkCtrlAddrRange.decode(reader, reader.size(), $undefined, _depth + 1, message.delDeviceRange);
                                message.operation = "delDeviceRange";
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return NetworkCtrl;
            })();

            v1.NetworkCtrlAddr = (function() {

                /**
                 * Properties of a NetworkCtrlAddr.
                 * @typedef {Object} sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties
                 * @property {string|null} [networkAddr] NetworkCtrlAddr networkAddr
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of a NetworkCtrlAddr.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface INetworkCtrlAddr
                 * @augments sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties instead.
                 */

                /**
                 * Shape of a NetworkCtrlAddr.
                 * @typedef {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties} sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape
                 */

                /**
                 * Constructs a new NetworkCtrlAddr.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents a NetworkCtrlAddr.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var NetworkCtrlAddr = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * NetworkCtrlAddr networkAddr.
                 * @member {string} networkAddr
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddr
                 * @instance
                 */
                NetworkCtrlAddr.prototype.networkAddr = "";

                /**
                 * Creates a new NetworkCtrlAddr instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddr
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddr} NetworkCtrlAddr instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape): sylvia_iot.sdk.v1.NetworkCtrlAddr & sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties): sylvia_iot.sdk.v1.NetworkCtrlAddr;
                 * }}
                 */
                NetworkCtrlAddr.create = function(properties) {
                    return new NetworkCtrlAddr(properties);
                };

                /**
                 * Encodes the specified NetworkCtrlAddr message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrlAddr.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddr
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties} message NetworkCtrlAddr message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                NetworkCtrlAddr.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.networkAddr != null && $Object.hasOwnProperty.call(message, "networkAddr") && message.networkAddr !== "")
                        writer.uint32(/* id 1, wireType 2 =*/10).string(message.networkAddr);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes a NetworkCtrlAddr message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddr
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddr & sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape} NetworkCtrlAddr
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                NetworkCtrlAddr.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.NetworkCtrlAddr();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.networkAddr = value;
                                else
                                    delete message.networkAddr;
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return NetworkCtrlAddr;
            })();

            v1.NetworkCtrlAddrs = (function() {

                /**
                 * Properties of a NetworkCtrlAddrs.
                 * @typedef {Object} sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties
                 * @property {Array.<string>|null} [networkAddrs] NetworkCtrlAddrs networkAddrs
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of a NetworkCtrlAddrs.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface INetworkCtrlAddrs
                 * @augments sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties instead.
                 */

                /**
                 * Shape of a NetworkCtrlAddrs.
                 * @typedef {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties} sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape
                 */

                /**
                 * Constructs a new NetworkCtrlAddrs.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents a NetworkCtrlAddrs.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var NetworkCtrlAddrs = function (properties) {
                    this.networkAddrs = [];
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * NetworkCtrlAddrs networkAddrs.
                 * @member {Array.<string>} networkAddrs
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrs
                 * @instance
                 */
                NetworkCtrlAddrs.prototype.networkAddrs = $util.emptyArray;

                /**
                 * Creates a new NetworkCtrlAddrs instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrs
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddrs} NetworkCtrlAddrs instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape): sylvia_iot.sdk.v1.NetworkCtrlAddrs & sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties): sylvia_iot.sdk.v1.NetworkCtrlAddrs;
                 * }}
                 */
                NetworkCtrlAddrs.create = function(properties) {
                    return new NetworkCtrlAddrs(properties);
                };

                /**
                 * Encodes the specified NetworkCtrlAddrs message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrlAddrs.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrs
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties} message NetworkCtrlAddrs message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                NetworkCtrlAddrs.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.networkAddrs != null && message.networkAddrs.length)
                        for (var i = 0; i < message.networkAddrs.length; ++i)
                            writer.uint32(/* id 1, wireType 2 =*/10).string(message.networkAddrs[i]);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes a NetworkCtrlAddrs message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrs
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddrs & sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape} NetworkCtrlAddrs
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                NetworkCtrlAddrs.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.NetworkCtrlAddrs();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if (!(message.networkAddrs && message.networkAddrs.length))
                                    message.networkAddrs = [];
                                message.networkAddrs.push(reader.stringVerify());
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return NetworkCtrlAddrs;
            })();

            v1.NetworkCtrlAddrRange = (function() {

                /**
                 * Properties of a NetworkCtrlAddrRange.
                 * @typedef {Object} sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties
                 * @property {string|null} [startAddr] NetworkCtrlAddrRange startAddr
                 * @property {string|null} [endAddr] NetworkCtrlAddrRange endAddr
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */

                /**
                 * Properties of a NetworkCtrlAddrRange.
                 * @memberof sylvia_iot.sdk.v1
                 * @interface INetworkCtrlAddrRange
                 * @augments sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties
                 * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties instead.
                 */

                /**
                 * Shape of a NetworkCtrlAddrRange.
                 * @typedef {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties} sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape
                 */

                /**
                 * Constructs a new NetworkCtrlAddrRange.
                 * @memberof sylvia_iot.sdk.v1
                 * @classdesc Represents a NetworkCtrlAddrRange.
                 * @constructor
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties=} [properties] Properties to set
                 * @property {Array.<Uint8Array>} [$unknowns] Unknown fields preserved while decoding when enabled
                 */
                var NetworkCtrlAddrRange = function (properties) {
                    if (properties)
                        for (var keys = $Object.keys(properties), i = 0; i < keys.length; ++i)
                            if (properties[keys[i]] != null && keys[i] !== "__proto__")
                                this[keys[i]] = properties[keys[i]];
                };

                /**
                 * NetworkCtrlAddrRange startAddr.
                 * @member {string} startAddr
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrRange
                 * @instance
                 */
                NetworkCtrlAddrRange.prototype.startAddr = "";

                /**
                 * NetworkCtrlAddrRange endAddr.
                 * @member {string} endAddr
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrRange
                 * @instance
                 */
                NetworkCtrlAddrRange.prototype.endAddr = "";

                /**
                 * Creates a new NetworkCtrlAddrRange instance using the specified properties.
                 * @function create
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrRange
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties=} [properties] Properties to set
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddrRange} NetworkCtrlAddrRange instance
                 * @type {{
                 *   (properties: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape): sylvia_iot.sdk.v1.NetworkCtrlAddrRange & sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape;
                 *   (properties?: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties): sylvia_iot.sdk.v1.NetworkCtrlAddrRange;
                 * }}
                 */
                NetworkCtrlAddrRange.create = function(properties) {
                    return new NetworkCtrlAddrRange(properties);
                };

                /**
                 * Encodes the specified NetworkCtrlAddrRange message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrlAddrRange.verify|verify} messages.
                 * @function encode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrRange
                 * @static
                 * @param {sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties} message NetworkCtrlAddrRange message or plain object to encode
                 * @param {$protobuf.Writer} [writer] Writer to encode to
                 * @returns {$protobuf.Writer} Writer
                 */
                NetworkCtrlAddrRange.encode = function (message, writer, _depth) {
                    if (!writer)
                        writer = $Writer.create();
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $util.recursionLimit)
                        throw $Error("max depth exceeded");
                    if (message.startAddr != null && $Object.hasOwnProperty.call(message, "startAddr") && message.startAddr !== "")
                        writer.uint32(/* id 1, wireType 2 =*/10).string(message.startAddr);
                    if (message.endAddr != null && $Object.hasOwnProperty.call(message, "endAddr") && message.endAddr !== "")
                        writer.uint32(/* id 2, wireType 2 =*/18).string(message.endAddr);
                    if (message.$unknowns != null && $Object.hasOwnProperty.call(message, "$unknowns"))
                        for (var i = 0; i < message.$unknowns.length; ++i)
                            writer.raw(message.$unknowns[i]);
                    return writer;
                };

                /**
                 * Decodes a NetworkCtrlAddrRange message from the specified reader or buffer.
                 * @function decode
                 * @memberof sylvia_iot.sdk.v1.NetworkCtrlAddrRange
                 * @static
                 * @param {$protobuf.Reader|Uint8Array} reader Reader or buffer to decode from
                 * @param {number} [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddrRange & sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape} NetworkCtrlAddrRange
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                NetworkCtrlAddrRange.decode = function (reader, length, _end, _depth, _target) {
                    if (!(reader instanceof $Reader))
                        reader = $Reader.create(reader);
                    if (_depth === $undefined)
                        _depth = 0;
                    if (_depth > $Reader.recursionLimit)
                        throw $Error("max depth exceeded");
                    var end, message, value;
                    if (length === $undefined)
                        end = reader.len;
                    else {
                        end = reader.pos + length;
                        if (end > reader.len)
                            throw $RangeError("index out of range");
                        length = reader.len;
                        reader.len = end;
                    }
                    message = _target || new $root.sylvia_iot.sdk.v1.NetworkCtrlAddrRange();
                    while (reader.pos < end) {
                        var start = reader.pos;
                        var tag = reader.tag();
                        if (tag === _end) {
                            _end = $undefined;
                            break;
                        }
                        var wireType = tag & 7;
                        switch (tag >>>= 3) {
                        case 1: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.startAddr = value;
                                else
                                    delete message.startAddr;
                                continue;
                            }
                        case 2: {
                                if (wireType !== 2)
                                    break;
                                if ((value = reader.stringVerify()).length)
                                    message.endAddr = value;
                                else
                                    delete message.endAddr;
                                continue;
                            }
                        }
                        reader.skipType(wireType, _depth, tag);
                        if (!reader.discardUnknown) {
                            $util.makeProp(message, "$unknowns", false);
                            (message.$unknowns || (message.$unknowns = [])).push(reader.raw(start, reader.pos));
                        }
                    }
                    if (length !== $undefined) {
                        if (reader.pos !== end)
                            throw $RangeError("index out of range");
                        reader.len = length;
                    }
                    if (_end !== $undefined)
                        throw $Error("missing end group");
                    return message;
                };

                return NetworkCtrlAddrRange;
            })();

            return v1;
        })();

        return sdk;
    })();

    return sylvia_iot;
})();

module.exports = $root;
