import { ConsumerFilter } from "./client"
import { ConnectionInfo, Connection } from "./connection"
import { ConnectionPool } from "./connection_pool"
import { Logger } from "./logger"
import { ConsumerCreditPolicy, defaultCreditPolicy } from "./consumer_credit_policy"
import { Message } from "./publisher"
import { Offset } from "./requests/subscribe_request"
import { inspect } from "util"

/**
 * Message handler function for processing consumed messages
 */
export type ConsumerFunc = (message: Message) => Promise<void> | void

/**
 * Listener invoked when a single active consumer becomes active
 *
 * Returns the offset from which the consumer should start consuming.
 * Typically used to restore the last processed offset from a database.
 */
export type ConsumerUpdateListener = (consumerRef: string, streamName: string) => Promise<Offset>

/**
 * Compute an extended consumer ID that includes the connection ID
 *
 * @param consumerId - The numeric consumer ID
 * @param connectionId - The connection ID
 * @returns An extended consumer ID in the format "consumerId@connectionId"
 */
export const computeExtendedConsumerId = (consumerId: number, connectionId: string) => {
  return `${consumerId}@${connectionId}`
}

/**
 * Interface for consuming messages from a RabbitMQ stream
 *
 * Consumers receive messages from a stream starting at a specified offset.
 * They support features like offset tracking, single active consumer mode,
 * and credit-based flow control.
 */
export interface Consumer {
  /**
   * Close the consumer: unsubscribe it from the stream, remove it from the client and release its connection.
   * It always completes, even if the server cannot be reached; calling it again has no further effect.
   */
  close(): Promise<void>

  /**
   * Store the stream offset on the server
   *
   * @param {bigint} offsetValue - The value of the offset to save, if not specified the local offset is used
   * @throws {SocketNotOpenError} If the connection's socket is not open, for example after the connection was lost
   */
  storeOffset(offsetValue?: bigint): Promise<void>

  /**
   * Whether the broker delivers messages to this consumer.
   *
   * @see deactivatedSignal for a signal that aborts when the consumer is deactivated
   */
  isActive(): boolean

  /**
   * Aborts when this consumer is deactivated: the broker gave the stream to another consumer, the connection was
   * lost, or the consumer was closed. It is already aborted while the consumer is not active.
   *
   * A new signal is generated each time the consumer becomes active, so read it once per message: a signal that
   * was read earlier stays aborted.
   *
   * @see isActive for checking if the consumer is currently active
   */
  readonly deactivatedSignal: AbortSignal

  /**
   * Get the saved offset on the server
   *
   * @returns {bigint} The value of the stream offset
   */
  queryOffset(): Promise<bigint>

  /**
   * Get the stream local offset
   */
  getOffset(): bigint

  /**
   * Gets the infos of the publisher's connection
   *
   * @returns {ConnectionInfo} Infos on the publisher's connection
   */
  getConnectionInfo(): ConnectionInfo

  /**
   * Updates the offset of the consumer instance
   *
   * @param {Offset} offset - The new offset to set
   */
  updateConsumerOffset(offset: Offset): void

  consumerId: number
  consumerRef?: string
  readonly extendedId: string
  readonly streamName: string
}

/**
 * Implementation of a stream consumer
 *
 * StreamConsumer handles message consumption from a RabbitMQ stream with features:
 * - Automatic offset tracking
 * - Credit-based flow control for back-pressure
 * - Single active consumer support for high availability
 * - Server-side and client-side offset storage
 * - Message filtering
 *
 * The consumer uses a credit policy to control how many message chunks are buffered.
 * The default policy processes chunks sequentially to maintain message order.
 *
 * @example
 * ```typescript
 * // Basic consumer
 * const consumer = await client.declareConsumer(
 *   { stream: 'my-stream', offset: Offset.first() },
 *   (message) => console.log(message.content.toString())
 * );
 *
 * // Consumer with offset tracking
 * const consumer = await client.declareConsumer(
 *   {
 *     stream: 'my-stream',
 *     offset: Offset.first(),
 *     consumerRef: 'my-consumer'
 *   },
 *   async (message) => {
 *     await processMessage(message);
 *     await consumer.storeOffset(); // Store current offset
 *   }
 * );
 * ```
 */
export class StreamConsumer implements Consumer {
  private connection: Connection
  private stream: string
  public consumerId: number
  public consumerRef?: string
  public consumerTag?: string
  public offset: Offset
  public consumerUpdateListener?: ConsumerUpdateListener
  private clientLocalOffset: Offset
  private creditsHandler: ConsumerCreditPolicy
  private consumerHandle: ConsumerFunc
  private closed: boolean
  private activation: AbortController
  private onClosed?: (consumer: StreamConsumer) => void
  private logger: Logger
  private singleActive: boolean = false

  constructor(
    private pool: ConnectionPool,
    handle: ConsumerFunc,
    params: {
      connection: Connection
      stream: string
      consumerId: number
      consumerRef?: string
      consumerTag?: string
      offset: Offset
      creditPolicy?: ConsumerCreditPolicy
      singleActive?: boolean
      consumerUpdateListener?: ConsumerUpdateListener
      logger: Logger
      onClosed?: (consumer: StreamConsumer) => void
    },
    readonly filter?: ConsumerFilter
  ) {
    this.connection = params.connection
    this.stream = params.stream
    this.consumerId = params.consumerId
    this.consumerRef = params.consumerRef
    this.offset = params.offset
    this.clientLocalOffset = this.offset.clone()
    this.connection.incrRefCount()
    this.creditsHandler = params.creditPolicy || defaultCreditPolicy
    this.consumerHandle = handle
    this.consumerUpdateListener = params.consumerUpdateListener
    this.closed = false
    this.singleActive = params.singleActive ?? false
    this.logger = params.logger
    this.onClosed = params.onClosed
    this.activation = new AbortController()
    // A single active consumer is made active by the broker, before it delivers anything to it
    if (this.singleActive) this.activation.abort()
  }

  public isActive(): boolean {
    return !this.activation.signal.aborted
  }

  public get deactivatedSignal(): AbortSignal {
    return this.activation.signal
  }

  /**
   * Called by the client when the broker changes whether this consumer is the active one, and when the connection status changes
   */
  setActive(active: boolean): void {
    if (this.closed || active === this.isActive()) return
    if (active) {
      this.activation = new AbortController()
    } else {
      this.activation.abort()
    }
  }

  // Like the .NET client: a failed unsubscribe is logged and the consumer is closed anyway
  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true // from now on, deliveries for this consumer are ignored
    this.activation.abort()
    try {
      await this.connection.unsubscribe(this.consumerId)
    } catch (e) {
      this.logger.warn(`Unsubscribe failed for consumer ${this.extendedId}, closing it anyway: ${inspect(e)}`)
    }
    // leave the client's registry before the id is freed, so the id cannot be reused while still registered
    if (this.onClosed) this.onClosed(this)
    await this.pool.releaseConnection(this.connection, true)
    this.connection.freeConsumerId(this.consumerId)
  }

  async automaticClose(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.activation.abort()
    await this.pool.releaseConnection(this.connection, false)
    this.connection.freeConsumerId(this.consumerId)
  }

  public storeOffset(offsetValue?: bigint): Promise<void> {
    if (!this.consumerRef) throw new Error("ConsumerReference must be defined in order to use this!")
    const offset = offsetValue ? offsetValue : this.clientLocalOffset.value ?? 0n
    return this.connection.storeOffset({ stream: this.stream, reference: this.consumerRef, offsetValue: offset })
  }

  public queryOffset(): Promise<bigint> {
    if (!this.consumerRef) throw new Error("ConsumerReference must be defined in order to use this!")
    return this.connection.queryOffset({ stream: this.stream, reference: this.consumerRef })
  }

  getOffset(): bigint {
    return this.clientLocalOffset.value ?? 0n
  }

  public getConnectionInfo(): ConnectionInfo {
    const { host, port, id, readable, localPort, ready, vhost } = this.connection.getConnectionInfo()
    return { host, port, id, readable, localPort, ready, vhost }
  }

  public async handle(message: Message) {
    // An inactive consumer does not get the rest of a chunk it already received, the new active consumer handles them
    if (this.closed || !this.isActive() || this.isMessageOffsetLessThanConsumers(message)) return
    await this.consumerHandle(message)
    this.maybeUpdateLocalOffset(message)
  }

  public get streamName(): string {
    return this.stream
  }

  public get extendedId(): string {
    return computeExtendedConsumerId(this.consumerId, this.connection.connectionId)
  }

  public get creditPolicy() {
    return this.creditsHandler
  }

  public get isSingleActive() {
    return this.singleActive
  }

  public updateConsumerOffset(offset: Offset) {
    this.offset = offset.clone()
    this.clientLocalOffset = offset.clone()
  }

  private maybeUpdateLocalOffset(message: Message) {
    if (message.offset !== undefined) this.clientLocalOffset = Offset.offset(message.offset)
  }

  // TODO -- Find better name?
  private isMessageOffsetLessThanConsumers(message: Message) {
    return this.offset.type === "numeric" && message.offset !== undefined && message.offset < this.offset.value!
  }
}
