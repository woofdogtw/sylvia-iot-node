'use strict';

module.exports = {
  /**
   * Data types.
   *
   * @name DataTypes
   * @readonly
   * @enum {string}
   */
  DataTypes: {
    /** @memberof DataTypes */
    Boolean: 'boolean',
    Function: 'function',
    Number: 'number',
    Object: 'object',
    String: 'string',
  },
  /**
   * Error codes of {@link GmqError}. The names are the same as the Rust implementation.
   *
   * @name Errors
   * @readonly
   * @enum {string}
   */
  Errors: {
    /**
     * The confirm of a reliable queue is not received in time. The message may have been
     * delivered.
     */
    ConfirmTimeout: 'ConfirmTimeout',
    /** The connection or the queue is not connected in time. */
    ConnectTimeout: 'ConnectTimeout',
    /**
     * The connection or the channel is closed before receiving the confirm of a reliable queue.
     * The message may have been delivered.
     */
    ConnectionLost: 'ConnectionLost',
    /** The broker rejected the message of a reliable queue. */
    Nacked: 'Nacked',
    /** The queue does not have the message handler. */
    NoMsgHandler: 'NoMsgHandler',
    /**
     * The connection is not connected or the queue (topic) is not connected
     * (declared/subscribed).
     */
    NotConnected: 'NotConnected',
    /** The queue is a receiver that cannot send messages. */
    QueueIsReceiver: 'QueueIsReceiver',
    /** No receiver can receive the message of a reliable unicast queue. */
    Unroutable: 'Unroutable',
    /** The message exceeds the maximum packet size of the connection (MQTT only). */
    PacketTooLarge: 'PacketTooLarge',
  },
  /**
   * Events.
   *
   * @name Events
   * @readonly
   * @enum {string}
   */
  Events: {
    /**
     * Errors of connections and queues. The event is emitted only when there are listeners, so
     * errors without listeners do not throw.
     */
    Error: 'error',
    Status: 'status',
  },
  QueuePattern: /^[a-z0-9_-]+([\.]{1}[a-z0-9_-]+)*$/,
  /**
   * Connection/Queue status.
   *
   * @name Status
   * @readonly
   * @enum {Symbol}
   */
  Status: {
    Closing: Symbol('Closing'),
    Closed: Symbol('Closed'),
    Connecting: Symbol('Connecting'),
    Connected: Symbol('Connected'),
    Disconnected: Symbol('Disconnected'),
  },
};
