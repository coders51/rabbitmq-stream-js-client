import { SimpleStringCache } from "./cache"
import { Client, ConnectionClosedListener, RoutingStrategy } from "./client"
import { CompressionType } from "./compression"
import { murmur32 } from "./hash/murmur32"
import { LruCache } from "./lru_cache"
import { FilterFunc, Message, MessageOptions, Publisher, SendResult } from "./publisher"
import { bigIntMax } from "./util"

const DEFAULT_ROUTING_CACHE_SIZE = 10_000

export type MessageKeyExtractorFunction = (content: string, opts: MessageOptions) => string | undefined

type SuperStreamPublisherParams = {
  locator: Client
  superStream: string
  publisherRef?: string
  routingStrategy?: RoutingStrategy
  keyExtractor?: MessageKeyExtractorFunction
  filter?: FilterFunc
  routingCacheSize?: number
  routingCache?: SimpleStringCache
  connectionClosedListener?: ConnectionClosedListener
}

export type SuperStreamMessageOptions = MessageOptions & {
  /**
   * Provide a routingKey here to avoid needing the key extractor
   */
  routingKey?: string
}

export type SuperStreamMessage = Message & SuperStreamMessageOptions

export interface SuperPublisher {
  close(): Promise<void>
  send(message: Buffer, opts: SuperStreamMessageOptions): Promise<SendResult>
  basicSend(publishingId: bigint, message: Buffer, opts: SuperStreamMessageOptions): Promise<SendResult>
  sendSubEntries(messages: SuperStreamMessage[], compressionType?: CompressionType): Promise<void>
  getLastPublishingId(): Promise<bigint>

  readonly superStream: string
}

export class SuperStreamPublisher implements SuperPublisher {
  private locator: Client
  private partitions: string[] = []
  private publishers: Map<string, Publisher> = new Map()
  readonly superStream: string
  private publisherRef: string | undefined
  private keyExtractor: MessageKeyExtractorFunction
  private routingStrategy: RoutingStrategy
  private routingCache: SimpleStringCache
  private filter?: FilterFunc
  private connectionClosedListener?: ConnectionClosedListener

  private constructor(params: SuperStreamPublisherParams) {
    this.locator = params.locator
    this.publisherRef = params.publisherRef
    this.superStream = params.superStream
    this.routingStrategy = params.routingStrategy ?? "hash"
    this.keyExtractor = params.keyExtractor ?? (() => undefined)
    this.filter = params.filter
    this.routingCache = params.routingCache ?? new LruCache(params.routingCacheSize ?? DEFAULT_ROUTING_CACHE_SIZE)
    this.connectionClosedListener = params.connectionClosedListener
  }

  static async create(params: SuperStreamPublisherParams): Promise<SuperStreamPublisher> {
    const superStreamPublisher = new SuperStreamPublisher(params)
    await superStreamPublisher.start()
    return superStreamPublisher
  }

  public async start(): Promise<void> {
    this.partitions = await this.locator.queryPartitions({ superStream: this.superStream })
  }

  public async close(): Promise<void> {
    await Promise.all([...this.publishers.values()].map((p) => p.close()))
    this.publishers = new Map()
  }

  public async send(message: Buffer, opts: SuperStreamMessageOptions): Promise<SendResult> {
    const partition = await this.routeMessage(message, opts)
    const publisher = await this.getPublisher(partition)
    return publisher.send(message, opts)
  }

  public async basicSend(publishingId: bigint, message: Buffer, opts: SuperStreamMessageOptions): Promise<SendResult> {
    const partition = await this.routeMessage(message, opts)
    const publisher = await this.getPublisher(partition)
    return publisher.basicSend(publishingId, message, opts)
  }

  public async sendSubEntries(messages: SuperStreamMessage[], compressionType: CompressionType = CompressionType.None) {
    // route all messages
    const messagesByPartition: Map<string, SuperStreamMessage[]> = new Map()
    await Promise.all(
      messages.map(async (m) => {
        const partition = await this.routeMessage(m.content, m)
        let msgs = messagesByPartition.get(partition)
        if (!msgs) {
          msgs = []
          messagesByPartition.set(partition, msgs)
        }
        msgs.push(m)
      })
    )

    // init all publishers, in sequence in order to avoid instantiating two publishers for the same node
    const partitions = [...messagesByPartition.keys()]
    for (const p of partitions) {
      await this.getPublisher(p)
    }

    // send all messages in parallel
    await Promise.all(
      partitions.map(async (p) => {
        const pub = await this.getPublisher(p)
        return pub.sendSubEntries(messagesByPartition.get(p) ?? [], compressionType)
      })
    )
  }

  public async getLastPublishingId(): Promise<bigint> {
    return bigIntMax(await Promise.all([...this.publishers.values()].map((p) => p.getLastPublishingId()))) ?? 0n
  }

  private async routeMessage(messageContent: Buffer, msg: SuperStreamMessageOptions): Promise<string> {
    const routingKey = msg.routingKey ?? this.keyExtractor(messageContent.toString(), msg)
    if (!routingKey) {
      throw new Error(`Routing key is empty or undefined with the provided extractor`)
    }

    if (this.routingStrategy === "hash") {
      const hash = murmur32(routingKey)
      const partitionIndex = hash % this.partitions.length
      return this.partitions[partitionIndex]
    }

    const cacheKey = this.superStream + ":" + routingKey

    let partition = this.routingCache.get(cacheKey)
    if (!partition) {
      const targetPartitions = await this.locator.routeQuery({ routingKey, superStream: this.superStream })
      if (!targetPartitions.length) {
        throw new Error(`The server did not return any partition for routing key: ${routingKey}`)
      }
      partition = targetPartitions.find((tp) => this.partitions.find((p) => p === tp))
      if (!partition) {
        throw new Error(
          `Key routing strategy failed: server returned partitions ${targetPartitions} but no match was found`
        )
      }
      this.routingCache.set(cacheKey, partition)
    }

    return partition
  }

  private async getPublisher(partition: string): Promise<Publisher> {
    const publisher = this.publishers.get(partition)
    if (publisher) {
      return publisher
    }
    return this.initPublisher(partition)
  }

  private async initPublisher(partition: string): Promise<Publisher> {
    const publisher: Publisher = await this.locator.declarePublisher(
      {
        stream: partition,
        publisherRef: this.publisherRef,
        connectionClosedListener: (hadError) => {
          // the publisher is dead: forget it so the next send declares a fresh one
          if (this.publishers.get(partition) === publisher) {
            this.publishers.delete(partition)
          }
          this.connectionClosedListener?.(hadError)
        },
      },
      this.filter
    )
    this.publishers.set(partition, publisher)
    return publisher
  }
}
