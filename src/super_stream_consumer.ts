import { Consumer, ConsumerUpdateListener } from "./consumer"
import { Client, ConnectionClosedListener, ConsumerFilter } from "./client"
import { ConsumerCreditPolicy, defaultCreditPolicy } from "./consumer_credit_policy"
import { Message } from "./publisher"
import { Offset } from "./requests/subscribe_request"

export type SuperStreamConsumerFunc = (msg: Message, consumer: Consumer) => Promise<void> | void

export interface SuperConsumer {
  close(): Promise<void>

  readonly consumerRef: string
  readonly superStream: string
}

export class SuperStreamConsumer implements SuperConsumer {
  private consumers: Map<string, Consumer> = new Map<string, Consumer>()
  public consumerRef: string
  readonly superStream: string
  private locator: Client
  private partitions: string[]
  private offset: Offset
  private creditPolicy: ConsumerCreditPolicy
  private filter?: ConsumerFilter
  private consumerUpdateListener?: ConsumerUpdateListener
  private connectionClosedListener?: ConnectionClosedListener

  private constructor(
    readonly handle: SuperStreamConsumerFunc,
    params: {
      superStream: string
      locator: Client
      partitions: string[]
      consumerRef: string
      offset: Offset
      creditPolicy?: ConsumerCreditPolicy
      filter?: ConsumerFilter
      consumerUpdateListener?: ConsumerUpdateListener
      connectionClosedListener?: ConnectionClosedListener
    }
  ) {
    this.superStream = params.superStream
    this.consumerRef = params.consumerRef
    this.locator = params.locator
    this.partitions = params.partitions
    this.offset = params.offset
    this.creditPolicy = params.creditPolicy || defaultCreditPolicy
    this.filter = params.filter
    this.consumerUpdateListener = params.consumerUpdateListener
    this.connectionClosedListener = params.connectionClosedListener
  }

  async start(): Promise<void> {
    await Promise.all(
      this.partitions.map(async (p) => {
        const partitionConsumer = await this.locator.declareConsumer(
          {
            stream: p,
            consumerRef: this.consumerRef,
            offset: this.offset,
            singleActive: true,
            consumerUpdateListener: this.consumerUpdateListener,
            connectionClosedListener: this.connectionClosedListener,
            creditPolicy: this.creditPolicy,
            filter: this.filter,
          },
          (msg) => {
            const consumer = this.consumers.get(p)
            if (consumer) {
              return this.handle(msg, consumer)
            }
          },
          this
        )
        this.consumers.set(p, partitionConsumer)
        return
      })
    )
  }

  static async create(
    handle: SuperStreamConsumerFunc,
    params: {
      superStream: string
      locator: Client
      partitions: string[]
      consumerRef: string
      offset: Offset
      creditPolicy?: ConsumerCreditPolicy
      filter?: ConsumerFilter
      consumerUpdateListener?: ConsumerUpdateListener
      connectionClosedListener?: ConnectionClosedListener
    }
  ): Promise<SuperStreamConsumer> {
    const superStreamConsumer = new SuperStreamConsumer(handle, params)
    await superStreamConsumer.start()
    return superStreamConsumer
  }

  async close(): Promise<void> {
    // closeConsumer throws for consumers the client no longer tracks (e.g. already closed by the client itself).
    // Compare instances rather than extendedIds: ids are recycled, so a stale partition could match a replacement.
    const registered = new Set<Consumer>(this.locator.getConsumers().map(({ consumer }) => consumer))
    await Promise.all(
      [...this.consumers.values()].filter((c) => registered.has(c)).map((c) => this.locator.closeConsumer(c.extendedId))
    )
    this.consumers.clear()
  }
}
