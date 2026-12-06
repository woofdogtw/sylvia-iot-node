import * as $protobuf from "protobufjs";
import Long = require("long");

/** Namespace sylvia_iot. */
export namespace sylvia_iot {

    /** Namespace sdk. */
    namespace sdk {

        /** Namespace v1. */
        namespace v1 {

            /**
             * Properties of an ApplicationUlData.
             * @deprecated Use sylvia_iot.sdk.v1.ApplicationUlData.$Properties instead.
             */
            interface IApplicationUlData extends sylvia_iot.sdk.v1.ApplicationUlData.$Properties {
            }

            /** Represents an ApplicationUlData. */
            class ApplicationUlData {

                /**
                 * Constructs a new ApplicationUlData.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.ApplicationUlData.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** ApplicationUlData dataId. */
                dataId: string;

                /** ApplicationUlData time. */
                time: (number|Long);

                /** ApplicationUlData pub. */
                pub: (number|Long);

                /** ApplicationUlData deviceId. */
                deviceId: string;

                /** ApplicationUlData networkId. */
                networkId: string;

                /** ApplicationUlData networkCode. */
                networkCode: string;

                /** ApplicationUlData networkAddr. */
                networkAddr: string;

                /** ApplicationUlData isPublic. */
                isPublic: boolean;

                /** ApplicationUlData profile. */
                profile: string;

                /** ApplicationUlData data. */
                data: Uint8Array;

                /** ApplicationUlData extension. */
                extension?: (Uint8Array|null);

                /**
                 * Creates a new ApplicationUlData instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns ApplicationUlData instance
                 */
                static create(properties: sylvia_iot.sdk.v1.ApplicationUlData.$Shape): sylvia_iot.sdk.v1.ApplicationUlData & sylvia_iot.sdk.v1.ApplicationUlData.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.ApplicationUlData.$Properties): sylvia_iot.sdk.v1.ApplicationUlData;

                /**
                 * Encodes the specified ApplicationUlData message. Does not implicitly {@link sylvia_iot.sdk.v1.ApplicationUlData.verify|verify} messages.
                 * @param message ApplicationUlData message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.ApplicationUlData.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes an ApplicationUlData message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.ApplicationUlData & sylvia_iot.sdk.v1.ApplicationUlData.$Shape} ApplicationUlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.ApplicationUlData & sylvia_iot.sdk.v1.ApplicationUlData.$Shape;
            }

            namespace ApplicationUlData {

                /** Properties of an ApplicationUlData. */
                interface $Properties {

                    /** ApplicationUlData dataId */
                    dataId?: (string|null);

                    /** ApplicationUlData time */
                    time?: (number|Long|null);

                    /** ApplicationUlData pub */
                    pub?: (number|Long|null);

                    /** ApplicationUlData deviceId */
                    deviceId?: (string|null);

                    /** ApplicationUlData networkId */
                    networkId?: (string|null);

                    /** ApplicationUlData networkCode */
                    networkCode?: (string|null);

                    /** ApplicationUlData networkAddr */
                    networkAddr?: (string|null);

                    /** ApplicationUlData isPublic */
                    isPublic?: (boolean|null);

                    /** ApplicationUlData profile */
                    profile?: (string|null);

                    /** ApplicationUlData data */
                    data?: (Uint8Array|null);

                    /** ApplicationUlData extension */
                    extension?: (Uint8Array|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of an ApplicationUlData. */
                type $Shape = sylvia_iot.sdk.v1.ApplicationUlData.$Properties;
            }

            /**
             * Properties of an ApplicationDlData.
             * @deprecated Use sylvia_iot.sdk.v1.ApplicationDlData.$Properties instead.
             */
            interface IApplicationDlData extends sylvia_iot.sdk.v1.ApplicationDlData.$Properties {
            }

            /** Represents an ApplicationDlData. */
            class ApplicationDlData {

                /**
                 * Constructs a new ApplicationDlData.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.ApplicationDlData.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** ApplicationDlData correlationId. */
                correlationId: string;

                /** ApplicationDlData deviceId. */
                deviceId?: (string|null);

                /** ApplicationDlData networkCode. */
                networkCode?: (string|null);

                /** ApplicationDlData networkAddr. */
                networkAddr?: (string|null);

                /** ApplicationDlData data. */
                data: Uint8Array;

                /** ApplicationDlData extension. */
                extension?: (Uint8Array|null);

                /**
                 * Creates a new ApplicationDlData instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns ApplicationDlData instance
                 */
                static create(properties: sylvia_iot.sdk.v1.ApplicationDlData.$Shape): sylvia_iot.sdk.v1.ApplicationDlData & sylvia_iot.sdk.v1.ApplicationDlData.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.ApplicationDlData.$Properties): sylvia_iot.sdk.v1.ApplicationDlData;

                /**
                 * Encodes the specified ApplicationDlData message. Does not implicitly {@link sylvia_iot.sdk.v1.ApplicationDlData.verify|verify} messages.
                 * @param message ApplicationDlData message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.ApplicationDlData.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes an ApplicationDlData message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.ApplicationDlData & sylvia_iot.sdk.v1.ApplicationDlData.$Shape} ApplicationDlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.ApplicationDlData & sylvia_iot.sdk.v1.ApplicationDlData.$Shape;
            }

            namespace ApplicationDlData {

                /** Properties of an ApplicationDlData. */
                interface $Properties {

                    /** ApplicationDlData correlationId */
                    correlationId?: (string|null);

                    /** ApplicationDlData deviceId */
                    deviceId?: (string|null);

                    /** ApplicationDlData networkCode */
                    networkCode?: (string|null);

                    /** ApplicationDlData networkAddr */
                    networkAddr?: (string|null);

                    /** ApplicationDlData data */
                    data?: (Uint8Array|null);

                    /** ApplicationDlData extension */
                    extension?: (Uint8Array|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of an ApplicationDlData. */
                type $Shape = sylvia_iot.sdk.v1.ApplicationDlData.$Properties;
            }

            /**
             * Properties of an ApplicationDlDataResp.
             * @deprecated Use sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties instead.
             */
            interface IApplicationDlDataResp extends sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties {
            }

            /** Represents an ApplicationDlDataResp. */
            class ApplicationDlDataResp {

                /**
                 * Constructs a new ApplicationDlDataResp.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** ApplicationDlDataResp correlationId. */
                correlationId: string;

                /** ApplicationDlDataResp dataId. */
                dataId?: (string|null);

                /** ApplicationDlDataResp error. */
                error?: (string|null);

                /** ApplicationDlDataResp message. */
                message?: (string|null);

                /**
                 * Creates a new ApplicationDlDataResp instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns ApplicationDlDataResp instance
                 */
                static create(properties: sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape): sylvia_iot.sdk.v1.ApplicationDlDataResp & sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties): sylvia_iot.sdk.v1.ApplicationDlDataResp;

                /**
                 * Encodes the specified ApplicationDlDataResp message. Does not implicitly {@link sylvia_iot.sdk.v1.ApplicationDlDataResp.verify|verify} messages.
                 * @param message ApplicationDlDataResp message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes an ApplicationDlDataResp message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.ApplicationDlDataResp & sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape} ApplicationDlDataResp
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.ApplicationDlDataResp & sylvia_iot.sdk.v1.ApplicationDlDataResp.$Shape;
            }

            namespace ApplicationDlDataResp {

                /** Properties of an ApplicationDlDataResp. */
                interface $Properties {

                    /** ApplicationDlDataResp correlationId */
                    correlationId?: (string|null);

                    /** ApplicationDlDataResp dataId */
                    dataId?: (string|null);

                    /** ApplicationDlDataResp error */
                    error?: (string|null);

                    /** ApplicationDlDataResp message */
                    message?: (string|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of an ApplicationDlDataResp. */
                type $Shape = sylvia_iot.sdk.v1.ApplicationDlDataResp.$Properties;
            }

            /**
             * Properties of a DlDataResult.
             * @deprecated Use sylvia_iot.sdk.v1.DlDataResult.$Properties instead.
             */
            interface IDlDataResult extends sylvia_iot.sdk.v1.DlDataResult.$Properties {
            }

            /** Represents a DlDataResult. */
            class DlDataResult {

                /**
                 * Constructs a new DlDataResult.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.DlDataResult.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** DlDataResult dataId. */
                dataId: string;

                /** DlDataResult status. */
                status: number;

                /** DlDataResult message. */
                message?: (string|null);

                /**
                 * Creates a new DlDataResult instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns DlDataResult instance
                 */
                static create(properties: sylvia_iot.sdk.v1.DlDataResult.$Shape): sylvia_iot.sdk.v1.DlDataResult & sylvia_iot.sdk.v1.DlDataResult.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.DlDataResult.$Properties): sylvia_iot.sdk.v1.DlDataResult;

                /**
                 * Encodes the specified DlDataResult message. Does not implicitly {@link sylvia_iot.sdk.v1.DlDataResult.verify|verify} messages.
                 * @param message DlDataResult message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.DlDataResult.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes a DlDataResult message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.DlDataResult & sylvia_iot.sdk.v1.DlDataResult.$Shape} DlDataResult
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.DlDataResult & sylvia_iot.sdk.v1.DlDataResult.$Shape;
            }

            namespace DlDataResult {

                /** Properties of a DlDataResult. */
                interface $Properties {

                    /** DlDataResult dataId */
                    dataId?: (string|null);

                    /** DlDataResult status */
                    status?: (number|null);

                    /** DlDataResult message */
                    message?: (string|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of a DlDataResult. */
                type $Shape = sylvia_iot.sdk.v1.DlDataResult.$Properties;
            }

            /**
             * Properties of a NetworkUlData.
             * @deprecated Use sylvia_iot.sdk.v1.NetworkUlData.$Properties instead.
             */
            interface INetworkUlData extends sylvia_iot.sdk.v1.NetworkUlData.$Properties {
            }

            /** Represents a NetworkUlData. */
            class NetworkUlData {

                /**
                 * Constructs a new NetworkUlData.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.NetworkUlData.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** NetworkUlData time. */
                time: (number|Long);

                /** NetworkUlData networkAddr. */
                networkAddr: string;

                /** NetworkUlData data. */
                data: Uint8Array;

                /** NetworkUlData extension. */
                extension?: (Uint8Array|null);

                /**
                 * Creates a new NetworkUlData instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns NetworkUlData instance
                 */
                static create(properties: sylvia_iot.sdk.v1.NetworkUlData.$Shape): sylvia_iot.sdk.v1.NetworkUlData & sylvia_iot.sdk.v1.NetworkUlData.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.NetworkUlData.$Properties): sylvia_iot.sdk.v1.NetworkUlData;

                /**
                 * Encodes the specified NetworkUlData message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkUlData.verify|verify} messages.
                 * @param message NetworkUlData message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.NetworkUlData.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes a NetworkUlData message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkUlData & sylvia_iot.sdk.v1.NetworkUlData.$Shape} NetworkUlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.NetworkUlData & sylvia_iot.sdk.v1.NetworkUlData.$Shape;
            }

            namespace NetworkUlData {

                /** Properties of a NetworkUlData. */
                interface $Properties {

                    /** NetworkUlData time */
                    time?: (number|Long|null);

                    /** NetworkUlData networkAddr */
                    networkAddr?: (string|null);

                    /** NetworkUlData data */
                    data?: (Uint8Array|null);

                    /** NetworkUlData extension */
                    extension?: (Uint8Array|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of a NetworkUlData. */
                type $Shape = sylvia_iot.sdk.v1.NetworkUlData.$Properties;
            }

            /**
             * Properties of a NetworkDlData.
             * @deprecated Use sylvia_iot.sdk.v1.NetworkDlData.$Properties instead.
             */
            interface INetworkDlData extends sylvia_iot.sdk.v1.NetworkDlData.$Properties {
            }

            /** Represents a NetworkDlData. */
            class NetworkDlData {

                /**
                 * Constructs a new NetworkDlData.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.NetworkDlData.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** NetworkDlData dataId. */
                dataId: string;

                /** NetworkDlData pub. */
                pub: (number|Long);

                /** NetworkDlData expiresIn. */
                expiresIn: (number|Long);

                /** NetworkDlData networkAddr. */
                networkAddr: string;

                /** NetworkDlData data. */
                data: Uint8Array;

                /** NetworkDlData extension. */
                extension?: (Uint8Array|null);

                /**
                 * Creates a new NetworkDlData instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns NetworkDlData instance
                 */
                static create(properties: sylvia_iot.sdk.v1.NetworkDlData.$Shape): sylvia_iot.sdk.v1.NetworkDlData & sylvia_iot.sdk.v1.NetworkDlData.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.NetworkDlData.$Properties): sylvia_iot.sdk.v1.NetworkDlData;

                /**
                 * Encodes the specified NetworkDlData message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkDlData.verify|verify} messages.
                 * @param message NetworkDlData message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.NetworkDlData.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes a NetworkDlData message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkDlData & sylvia_iot.sdk.v1.NetworkDlData.$Shape} NetworkDlData
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.NetworkDlData & sylvia_iot.sdk.v1.NetworkDlData.$Shape;
            }

            namespace NetworkDlData {

                /** Properties of a NetworkDlData. */
                interface $Properties {

                    /** NetworkDlData dataId */
                    dataId?: (string|null);

                    /** NetworkDlData pub */
                    pub?: (number|Long|null);

                    /** NetworkDlData expiresIn */
                    expiresIn?: (number|Long|null);

                    /** NetworkDlData networkAddr */
                    networkAddr?: (string|null);

                    /** NetworkDlData data */
                    data?: (Uint8Array|null);

                    /** NetworkDlData extension */
                    extension?: (Uint8Array|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of a NetworkDlData. */
                type $Shape = sylvia_iot.sdk.v1.NetworkDlData.$Properties;
            }

            /**
             * Properties of a NetworkCtrl.
             * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrl.$Properties instead.
             */
            interface INetworkCtrl extends sylvia_iot.sdk.v1.NetworkCtrl.$Properties {
            }

            /** Represents a NetworkCtrl. */
            class NetworkCtrl {

                /**
                 * Constructs a new NetworkCtrl.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.NetworkCtrl.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** NetworkCtrl time. */
                time: (number|Long);

                /** NetworkCtrl addDevice. */
                addDevice?: (sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null);

                /** NetworkCtrl addDeviceBulk. */
                addDeviceBulk?: (sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null);

                /** NetworkCtrl addDeviceRange. */
                addDeviceRange?: (sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null);

                /** NetworkCtrl delDevice. */
                delDevice?: (sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null);

                /** NetworkCtrl delDeviceBulk. */
                delDeviceBulk?: (sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null);

                /** NetworkCtrl delDeviceRange. */
                delDeviceRange?: (sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null);

                /** NetworkCtrl operation. */
                operation?: ("addDevice"|"addDeviceBulk"|"addDeviceRange"|"delDevice"|"delDeviceBulk"|"delDeviceRange");

                /**
                 * Creates a new NetworkCtrl instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns NetworkCtrl instance
                 */
                static create(properties: sylvia_iot.sdk.v1.NetworkCtrl.$Shape): sylvia_iot.sdk.v1.NetworkCtrl & sylvia_iot.sdk.v1.NetworkCtrl.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.NetworkCtrl.$Properties): sylvia_iot.sdk.v1.NetworkCtrl;

                /**
                 * Encodes the specified NetworkCtrl message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrl.verify|verify} messages.
                 * @param message NetworkCtrl message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.NetworkCtrl.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes a NetworkCtrl message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrl & sylvia_iot.sdk.v1.NetworkCtrl.$Shape} NetworkCtrl
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.NetworkCtrl & sylvia_iot.sdk.v1.NetworkCtrl.$Shape;
            }

            namespace NetworkCtrl {

                /** Properties of a NetworkCtrl. */
                interface $Properties {

                    /** NetworkCtrl time */
                    time?: (number|Long|null);

                    /** NetworkCtrl addDevice */
                    addDevice?: (sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null);

                    /** NetworkCtrl addDeviceBulk */
                    addDeviceBulk?: (sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null);

                    /** NetworkCtrl addDeviceRange */
                    addDeviceRange?: (sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null);

                    /** NetworkCtrl delDevice */
                    delDevice?: (sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties|null);

                    /** NetworkCtrl delDeviceBulk */
                    delDeviceBulk?: (sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties|null);

                    /** NetworkCtrl delDeviceRange */
                    delDeviceRange?: (sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties|null);

                    /** NetworkCtrl operation */
                    operation?: ("addDevice"|"addDeviceBulk"|"addDeviceRange"|"delDevice"|"delDeviceBulk"|"delDeviceRange");

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Narrowed shape of a NetworkCtrl. */
                type $Shape = {
                  time?: number|Long|null;
                  addDevice?: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape|null;
                  addDeviceBulk?: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape|null;
                  addDeviceRange?: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape|null;
                  delDevice?: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape|null;
                  delDeviceBulk?: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape|null;
                  delDeviceRange?: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape|null;
                  $unknowns?: Uint8Array[];
                } & (
                  ({ operation?: undefined; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "addDevice"; addDevice: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "addDeviceBulk"; addDevice?: null; addDeviceBulk: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "addDeviceRange"; addDevice?: null; addDeviceBulk?: null; addDeviceRange: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape; delDevice?: null; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "delDevice"; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape; delDeviceBulk?: null; delDeviceRange?: null }|{ operation?: "delDeviceBulk"; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape; delDeviceRange?: null }|{ operation?: "delDeviceRange"; addDevice?: null; addDeviceBulk?: null; addDeviceRange?: null; delDevice?: null; delDeviceBulk?: null; delDeviceRange: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape })
                );
            }

            /**
             * Properties of a NetworkCtrlAddr.
             * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties instead.
             */
            interface INetworkCtrlAddr extends sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties {
            }

            /** Represents a NetworkCtrlAddr. */
            class NetworkCtrlAddr {

                /**
                 * Constructs a new NetworkCtrlAddr.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** NetworkCtrlAddr networkAddr. */
                networkAddr: string;

                /**
                 * Creates a new NetworkCtrlAddr instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns NetworkCtrlAddr instance
                 */
                static create(properties: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape): sylvia_iot.sdk.v1.NetworkCtrlAddr & sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties): sylvia_iot.sdk.v1.NetworkCtrlAddr;

                /**
                 * Encodes the specified NetworkCtrlAddr message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrlAddr.verify|verify} messages.
                 * @param message NetworkCtrlAddr message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes a NetworkCtrlAddr message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddr & sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape} NetworkCtrlAddr
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.NetworkCtrlAddr & sylvia_iot.sdk.v1.NetworkCtrlAddr.$Shape;
            }

            namespace NetworkCtrlAddr {

                /** Properties of a NetworkCtrlAddr. */
                interface $Properties {

                    /** NetworkCtrlAddr networkAddr */
                    networkAddr?: (string|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of a NetworkCtrlAddr. */
                type $Shape = sylvia_iot.sdk.v1.NetworkCtrlAddr.$Properties;
            }

            /**
             * Properties of a NetworkCtrlAddrs.
             * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties instead.
             */
            interface INetworkCtrlAddrs extends sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties {
            }

            /** Represents a NetworkCtrlAddrs. */
            class NetworkCtrlAddrs {

                /**
                 * Constructs a new NetworkCtrlAddrs.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** NetworkCtrlAddrs networkAddrs. */
                networkAddrs: string[];

                /**
                 * Creates a new NetworkCtrlAddrs instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns NetworkCtrlAddrs instance
                 */
                static create(properties: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape): sylvia_iot.sdk.v1.NetworkCtrlAddrs & sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties): sylvia_iot.sdk.v1.NetworkCtrlAddrs;

                /**
                 * Encodes the specified NetworkCtrlAddrs message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrlAddrs.verify|verify} messages.
                 * @param message NetworkCtrlAddrs message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes a NetworkCtrlAddrs message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddrs & sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape} NetworkCtrlAddrs
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.NetworkCtrlAddrs & sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Shape;
            }

            namespace NetworkCtrlAddrs {

                /** Properties of a NetworkCtrlAddrs. */
                interface $Properties {

                    /** NetworkCtrlAddrs networkAddrs */
                    networkAddrs?: (string[]|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of a NetworkCtrlAddrs. */
                type $Shape = sylvia_iot.sdk.v1.NetworkCtrlAddrs.$Properties;
            }

            /**
             * Properties of a NetworkCtrlAddrRange.
             * @deprecated Use sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties instead.
             */
            interface INetworkCtrlAddrRange extends sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties {
            }

            /** Represents a NetworkCtrlAddrRange. */
            class NetworkCtrlAddrRange {

                /**
                 * Constructs a new NetworkCtrlAddrRange.
                 * @param [properties] Properties to set
                 */
                constructor(properties?: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties);

                /** Unknown fields preserved while decoding when enabled */
                $unknowns?: Uint8Array[];

                /** NetworkCtrlAddrRange startAddr. */
                startAddr: string;

                /** NetworkCtrlAddrRange endAddr. */
                endAddr: string;

                /**
                 * Creates a new NetworkCtrlAddrRange instance using the specified properties.
                 * @param [properties] Properties to set
                 * @returns NetworkCtrlAddrRange instance
                 */
                static create(properties: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape): sylvia_iot.sdk.v1.NetworkCtrlAddrRange & sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape;
                static create(properties?: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties): sylvia_iot.sdk.v1.NetworkCtrlAddrRange;

                /**
                 * Encodes the specified NetworkCtrlAddrRange message. Does not implicitly {@link sylvia_iot.sdk.v1.NetworkCtrlAddrRange.verify|verify} messages.
                 * @param message NetworkCtrlAddrRange message or plain object to encode
                 * @param [writer] Writer to encode to
                 * @returns Writer
                 */
                static encode(message: sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties, writer?: $protobuf.Writer): $protobuf.Writer;

                /**
                 * Decodes a NetworkCtrlAddrRange message from the specified reader or buffer.
                 * @param reader Reader or buffer to decode from
                 * @param [length] Message length if known beforehand
                 * @returns {sylvia_iot.sdk.v1.NetworkCtrlAddrRange & sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape} NetworkCtrlAddrRange
                 * @throws {Error} If the payload is not a reader or valid buffer
                 * @throws {$protobuf.util.ProtocolError} If required fields are missing
                 */
                static decode(reader: ($protobuf.Reader|Uint8Array), length?: number): sylvia_iot.sdk.v1.NetworkCtrlAddrRange & sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Shape;
            }

            namespace NetworkCtrlAddrRange {

                /** Properties of a NetworkCtrlAddrRange. */
                interface $Properties {

                    /** NetworkCtrlAddrRange startAddr */
                    startAddr?: (string|null);

                    /** NetworkCtrlAddrRange endAddr */
                    endAddr?: (string|null);

                    /** Unknown fields preserved while decoding when enabled */
                    $unknowns?: Uint8Array[];
                }

                /** Shape of a NetworkCtrlAddrRange. */
                type $Shape = sylvia_iot.sdk.v1.NetworkCtrlAddrRange.$Properties;
            }
        }
    }
}
