import { randomUUID } from "crypto"
import { Socket } from "net"
import tls from "node:tls"
import { inspect } from "util"
import { Compression, CompressionType, GzipCompression, NoneCompression } from "./compression"
import { Heartbeat } from "./heartbeat"
import { Logger } from "./logger"
import { SocketNotOpenError } from "./socket_not_open_error"
import { CloseRequest } from "./requests/close_request"
import { ExchangeCommandVersionsRequest } from "./requests/exchange_command_versions_request"
import { OpenRequest } from "./requests/open_request"
import { PROPERTIES as PEER_PROPERTIES, PeerPropertiesRequest } from "./requests/peer_properties_request"
import { BufferSizeParams, BufferSizeSettings, Request } from "./requests/request"
import { SaslAuthenticateRequest } from "./requests/sasl_authenticate_request"
import { SaslHandshakeRequest } from "./requests/sasl_handshake_request"
import { TuneRequest } from "./requests/tune_request"
import {
  ConsumerUpdateQueryListener,
  DeliverListener,
  DeliverV2Listener,
  MetadataUpdateListener,
  PublishConfirmListener,
  PublishErrorListener,
  ResponseDecoder,
} from "./response_decoder"
import { CloseResponse } from "./responses/close_response"
import { ExchangeCommandVersionsResponse } from "./responses/exchange_command_versions_response"
import { OpenResponse } from "./responses/open_response"
import { PeerPropertiesResponse } from "./responses/peer_properties_response"
import { Response } from "./responses/response"
import { SaslAuthenticateResponse } from "./responses/sasl_authenticate_response"
import { SaslHandshakeResponse } from "./responses/sasl_handshake_response"
import { TuneResponse } from "./responses/tune_response"
import {
  DEFAULT_FRAME_MAX,
  DEFAULT_SSL_CONFIG,
  DEFAULT_UNLIMITED_FRAME_MAX,
  REQUIRED_MANAGEMENT_VERSION,
  ResponseCode,
  isString,
  removeFrom,
} from "./util"
import { Version, checkServerDeclaredVersions, getClientSupportedVersions } from "./versions"
import { WaitingResponse } from "./waiting_response"
import {
  ClientListenersParams,
  ClientParams,
  ClosingParams,
  QueryOffsetParams,
  SSLConnectionParams,
  StoreOffsetParams,
} from "./client"
import { QueryPublisherResponse } from "./responses/query_publisher_response"
import { QueryPublisherRequest } from "./requests/query_publisher_request"
import { StoreOffsetRequest } from "./requests/store_offset_request"
import { QueryOffsetResponse } from "./responses/query_offset_response"
import { QueryOffsetRequest } from "./requests/query_offset_request"
import { coerce, lt } from "semver"
import EventEmitter from "events"
import { MetadataUpdateResponse } from "./responses/metadata_update_response"
import { MetadataInfo } from "./responses/raw_response"
import { IdAllocator } from "./id_allocator"
import { StreamResponseError } from "./stream_response_error"
import { UnsubscribeRequest } from "./requests/unsubscribe_request"
import { UnsubscribeResponse } from "./responses/unsubscribe_response"

/**
 * Callback invoked when a connection closes
 * @param hadError - True if the connection closed due to an error
 * @param connectionId - Id of the connection that closed; pass it to `Client.restart` to restart only that connection
 */
export type ConnectionClosedListener = (hadError: boolean, connectionId: string) => void

/**
 * Extended listener parameters for connections, including delivery and consumer update listeners
 */
export type ConnectionListenersParams = ClientListenersParams & {
  deliverV1?: DeliverListener
  deliverV2?: DeliverV2Listener
  consumer_update_query?: ConsumerUpdateQueryListener
}

/**
 * Parameters for creating a connection
 */
export type ConnectionParams = ClientParams & {
  listeners?: ConnectionListenersParams
  connectionId: string
}

/**
 * Information about the current state of a connection
 */
export type ConnectionInfo = {
  /** The host the connection is connected to */
  host: string
  /** The port the connection is connected to */
  port: number
  /** Unique identifier for this connection */
  id: string
  /** Whether the connection handshake has completed */
  ready: boolean
  /** The virtual host */
  vhost: string
  /** Whether the socket is readable */
  readable?: boolean
  /** Whether the socket is writable */
  writable?: boolean
  /** Local port number of the connection */
  localPort?: number
}

function extractHeartbeatInterval(heartbeatInterval: number, tuneResponse: TuneResponse): number {
  return heartbeatInterval === 0 ? tuneResponse.heartbeat : Math.min(heartbeatInterval, tuneResponse.heartbeat)
}

type ListenerEntry = {
  extendedId: string
  stream: string
}

/**
 * Represents a TCP/TLS connection to a RabbitMQ node
 *
 * The Connection class handles:
 * - Low-level socket management (TCP/TLS)
 * - Stream protocol handshake (peer properties, SASL auth, tuning, open)
 * - Request/response correlation and routing
 * - Heartbeat management
 * - Message encoding/decoding via ResponseDecoder
 * - Publisher and consumer ID generation
 *
 * Connections can be pooled and shared among multiple publishers/consumers
 * based on stream name, vhost, host, and purpose (publisher/consumer).
 */
export class Connection {
  public readonly hostname: string
  public readonly vhost: string
  public readonly leader: boolean
  public readonly streamName: string | undefined
  private socket: Socket
  private correlationId = 100
  private decoder: ResponseDecoder
  private receivedResponses: Response[] = []
  private waitingResponses: WaitingResponse<never>[] = []
  private heartbeat: Heartbeat
  private compressions = new Map<CompressionType, Compression>()
  private peerProperties: Record<string, string> = {}
  private readonly bufferSizeSettings: BufferSizeSettings
  private frameMax: number = DEFAULT_FRAME_MAX
  public readonly connectionId: string
  private connectionClosedListener: ConnectionClosedListener | undefined
  private serverEndpoint: { host: string; port: number } = { host: "", port: 5552 }
  private readonly serverDeclaredVersions: Version[] = []
  private refs: number = 0
  private filteringEnabled: boolean = false
  public userManuallyClose: boolean = false
  private setupCompleted: boolean = false
  private consumersIdAllocator: IdAllocator = new IdAllocator()
  private publishersIdAllocator: IdAllocator = new IdAllocator()
  private consumerListeners: ListenerEntry[] = []
  private publisherListeners: ListenerEntry[] = []
  private closeEventsEmitter = new EventEmitter()

  constructor(
    private readonly params: ConnectionParams,
    private readonly logger: Logger
  ) {
    this.hostname = params.hostname
    this.vhost = params.vhost
    this.leader = params.leader ?? false
    this.streamName = params.streamName
    if (params.frameMax) this.frameMax = params.frameMax
    this.socket = this.createSocket()
    this.heartbeat = new Heartbeat(this, this.logger)
    this.compressions.set(CompressionType.None, NoneCompression.create())
    this.compressions.set(CompressionType.Gzip, GzipCompression.create())
    this.decoder = new ResponseDecoder((...args) => this.responseReceived(...args), this.logger)
    this.bufferSizeSettings = params.bufferSizeSettings || {}
    this.connectionId = params.connectionId ?? randomUUID()
    this.connectionClosedListener = params.listeners?.connection_closed
    this.logSocket("new")
  }

  private createSocket() {
    const socket = this.params.ssl
      ? tls.connect(this.params.port, this.params.hostname, buildSSLParams(this.params.ssl))
      : new Socket().connect(this.params.port, this.params.hostname)
    if (this.params.socketTimeout) socket.setTimeout(this.params.socketTimeout)
    return socket
  }

  private registerSocketListeners(): Promise<Connection> {
    return new Promise((res, rej) => {
      this.socket.on("error", (err) => {
        this.logger.warn(
          `Error on connection ${this.connectionId} ${this.params.hostname}:${this.params.port} vhost:${this.params.vhost} err: ${err}`
        )
        return rej(err)
      })
      this.socket.on("connect", async () => {
        try {
          this.logger.info(`Connected to RabbitMQ ${this.params.hostname}:${this.params.port}`)
          this.peerProperties = (await this.exchangeProperties()).properties
          this.filteringEnabled = lt(coerce(this.rabbitManagementVersion)!, REQUIRED_MANAGEMENT_VERSION) ? false : true
          await this.auth({
            username: this.params.username,
            password: this.params.password,
            mechanism: this.params.mechanism ?? "PLAIN",
          })
          const { heartbeat } = await this.tune(this.params.heartbeat ?? 0)
          const connectionOpened = await this.open({ virtualHost: this.params.vhost })
          if (!connectionOpened.ok) return rej(connectionOpened.error)
          if (!this.heartbeat.started) this.heartbeat.start(heartbeat)
          await this.exchangeCommandVersions()
          this.setupCompleted = true
          return res(this)
        } catch (e) {
          return rej(e)
        }
      })
      this.socket.on("drain", () => this.logger.warn(`Draining ${this.params.hostname}:${this.params.port}`))
      this.socket.on("timeout", () => {
        this.logger.error(`Timeout ${this.params.hostname}:${this.params.port}`)
        return rej(new Error(`Timeout ${this.params.hostname}:${this.params.port}`))
      })
      this.socket.on("data", (data) => {
        this.heartbeat.reportLastMessageReceived()
        this.received(data)
      })
      this.socket.on("close", (had_error) => {
        this.setupCompleted = false
        this.logger.info(
          `Close event on socket for connection ${this.connectionId}, close cloud had_error? ${had_error}`
        )
        this.rejectWaitingResponses()
        if (this.connectionClosedListener && !this.userManuallyClose) {
          this.connectionClosedListener(had_error, this.connectionId)
        }
      })
    })
  }

  private unregisterSocketListeners() {
    this.socket.removeAllListeners("connect")
    this.socket.removeAllListeners("drain")
    this.socket.removeAllListeners("timeout")
    this.socket.removeAllListeners("data")
    this.socket.removeAllListeners("close")
  }

  /**
   * Restart the connection after a failure
   *
   * This recreates the socket and re-establishes the connection including
   * the full handshake process (peer properties, auth, tuning, open).
   * The previous socket is destroyed, so restarting a connection that is still
   * alive does not leave an orphaned connection (and its consumers) on the broker.
   *
   * @returns A promise that resolves when the connection is restarted
   */
  public async restart() {
    this.unregisterSocketListeners()
    this.rejectWaitingResponses()
    // Listeners are gone, so this can't trigger connectionClosedListener; the "error" listener is
    // intentionally kept so a late socket error is not unhandled.
    this.socket.destroy()
    this.socket = this.createSocket()
    await this.registerSocketListeners()
    this.logSocket("restarted")
  }

  /**
   * Create and connect a new Connection instance
   *
   * @param params - Connection parameters
   * @param logger - Logger instance
   * @returns A promise that resolves to a connected Connection
   */
  public static connect(params: ConnectionParams, logger: Logger): Promise<Connection> {
    const connection = Connection.create(params, logger)
    return connection.start()
  }

  /**
   * Create a new Connection instance without connecting
   *
   * @param params - Connection parameters
   * @param logger - Logger instance
   * @returns A new Connection instance
   */
  public static create(params: ConnectionParams, logger: Logger): Connection {
    return new Connection(params, logger)
  }

  /**
   * Start the connection by registering listeners and initiating the socket connection
   *
   * @returns A promise that resolves to the connection once handshake completes
   */
  public start(): Promise<Connection> {
    this.registerListeners(this.params.listeners)
    return this.registerSocketListeners()
  }

  public on(event: "metadata_update", listener: MetadataUpdateListener): void
  public on(event: "publish_confirm", listener: PublishConfirmListener): void
  public on(event: "publish_error", listener: PublishErrorListener): void
  public on(event: "deliverV1", listener: DeliverListener): void
  public on(event: "deliverV2", listener: DeliverV2Listener): void
  public on(event: "consumer_update_query", listener: ConsumerUpdateQueryListener): void
  public on(
    event:
      | "metadata_update"
      | "publish_confirm"
      | "publish_error"
      | "deliverV1"
      | "deliverV2"
      | "consumer_update_query",
    listener:
      | MetadataUpdateListener
      | PublishConfirmListener
      | PublishErrorListener
      | DeliverListener
      | DeliverV2Listener
      | ConsumerUpdateQueryListener
  ) {
    switch (event) {
      case "metadata_update":
        this.decoder.on("metadata_update", listener as MetadataUpdateListener)
        break
      case "publish_confirm":
        this.decoder.on("publish_confirm", listener as PublishConfirmListener)
        break
      case "publish_error":
        this.decoder.on("publish_error", listener as PublishErrorListener)
        break
      case "deliverV1":
        this.decoder.on("deliverV1", listener as DeliverListener)
        break
      case "deliverV2":
        this.decoder.on("deliverV2", listener as DeliverV2Listener)
        break
      case "consumer_update_query":
        this.decoder.on("consumer_update_query", listener as ConsumerUpdateQueryListener)
        break
      default:
        break
    }
  }

  private logSocket(prefix: string = "") {
    this.logger.info(
      `${prefix} socket for connection ${this.connectionId}: ${inspect([
        this.socket.readable,
        this.socket.writable,
        this.socket.localAddress,
        this.socket.localPort,
        this.socket.readyState,
      ])}`
    )
  }

  public registerForClosePublisher(
    publisherExtendedId: string,
    streamName: string,
    callback: () => void | Promise<void>
  ) {
    this.publisherListeners.push({ extendedId: publisherExtendedId, stream: streamName })
    this.closeEventsEmitter.once(`close_publisher_${publisherExtendedId}`, callback)
  }

  public registerForCloseConsumer(
    consumerExtendedId: string,
    streamName: string,
    callback: () => void | Promise<void>
  ) {
    this.consumerListeners.push({ extendedId: consumerExtendedId, stream: streamName })
    this.closeEventsEmitter.once(`close_consumer_${consumerExtendedId}`, callback)
  }

  private registerListeners(listeners?: ConnectionListenersParams) {
    this.decoder.on("metadata_update", (metadata) => {
      this.publisherListeners = notifyOnceClose(this.publisherListeners, metadata, this.closeEventsEmitter, "publisher")
      this.consumerListeners = notifyOnceClose(this.consumerListeners, metadata, this.closeEventsEmitter, "consumer")
    })

    if (listeners?.metadata_update) this.decoder.on("metadata_update", listeners.metadata_update)
    if (listeners?.publish_confirm) {
      const publishConfirmListener = listeners.publish_confirm
      this.decoder.on("publish_confirm", (confirm) => publishConfirmListener(confirm, this.connectionId))
    }
    if (listeners?.publish_error) {
      const publishErrorListener = listeners.publish_error
      this.decoder.on("publish_error", (confirm) => publishErrorListener(confirm, this.connectionId))
    }
    if (listeners?.deliverV1) this.decoder.on("deliverV1", listeners.deliverV1)
    if (listeners?.deliverV2) this.decoder.on("deliverV2", listeners.deliverV2)
    if (listeners?.consumer_update_query) this.decoder.on("consumer_update_query", listeners.consumer_update_query)
  }

  getCompression(compressionType: CompressionType) {
    const compression = this.compressions.get(compressionType)
    if (!compression) {
      throw new Error(
        "invalid compression or compression not yet implemented, to add a new compression use the specific api"
      )
    }

    return compression
  }

  registerCompression(compression: Compression) {
    const c = this.compressions.get(compression.getType())
    if (c) {
      throw new Error("compression already implemented")
    }
    this.compressions.set(compression.getType(), compression)
  }

  private async exchangeCommandVersions() {
    const versions = getClientSupportedVersions(this.peerProperties.version)
    const response = await this.sendAndWait<ExchangeCommandVersionsResponse>(
      new ExchangeCommandVersionsRequest(versions)
    )
    this.serverDeclaredVersions.push(...response.serverDeclaredVersions)
    return checkServerDeclaredVersions(this.serverVersions, this.logger, this.peerProperties.version)
  }

  /**
   * Send a request and wait for its response
   *
   * This method sends a request with a correlation ID and waits for the matching response.
   * The correlation ID is used to match requests with their responses.
   *
   * @param cmd - The request to send
   * @returns A promise that resolves to the response
   * @throws {Error} If the socket write fails or the response indicates an error
   */
  public sendAndWait<T extends Response>(cmd: Request): Promise<T> {
    return new Promise((res, rej) => {
      const correlationId = this.incCorrelationId()
      const bufferSizeParams = this.getBufferSizeParams()
      const body = cmd.toBuffer(bufferSizeParams, correlationId)
      this.logger.debug(
        `Write cmd key: ${cmd.key.toString(16)} - correlationId: ${correlationId}: data: ${inspect(
          body.toJSON()
        )} length: ${body.byteLength}`
      )
      this.socket.write(body, (err) => {
        this.logger.debug(
          `Write COMPLETED for cmd key: ${cmd.key.toString(16)} - correlationId: ${correlationId} err: ${err}`
        )
        if (err) {
          return rej(err)
        }
        this?.heartbeat?.reportLastMessageSent()
        res(this.waitResponse<T>({ correlationId, key: cmd.responseKey }))
      })
    })
  }

  private waitResponse<T extends Response>({ correlationId, key }: { correlationId: number; key: number }): Promise<T> {
    const response = removeFrom(this.receivedResponses, (r) => r.correlationId === correlationId)
    if (response) {
      if (response.key !== key) {
        throw new Error(
          `Error con correlationId: ${correlationId} waiting key: ${key.toString(
            16
          )} found key: ${response.key.toString(16)} `
        )
      }
      return response.ok ? Promise.resolve(response as T) : Promise.reject(response.code)
    }
    return new Promise((resolve, reject) => {
      this.waitingResponses.push(new WaitingResponse<T>(correlationId, key, { resolve, reject }))
    })
  }

  /**
   * Get information about the current connection state
   *
   * @returns Connection information including host, port, ready state, and socket state
   */
  public getConnectionInfo(): ConnectionInfo {
    return {
      host: this.serverEndpoint.host,
      port: this.serverEndpoint.port,
      id: this.connectionId,
      readable: this.socket.readable,
      writable: this.socket.writable,
      localPort: this.socket.localPort,
      ready: this.ready,
      vhost: this.vhost,
    }
  }

  private rejectWaitingResponses() {
    const pending = this.waitingResponses
    this.waitingResponses = []
    pending.forEach((wr) => wr.reject(new Error(`Connection ${this.connectionId} closed before receiving a response`)))
  }

  private responseReceived<T extends Response>(response: T) {
    const wr = removeFrom(this.waitingResponses as WaitingResponse<T>[], (x) => x.waitingFor(response))
    return wr ? wr.resolve(response) : this.receivedResponses.push(response)
  }

  private received(data: Buffer) {
    this.logger.debug(`Receiving ${data.length} bytes ... ${inspect(data)}`)
    this.decoder.add(data, (ct) => this.getCompression(ct))
  }

  private async exchangeProperties(): Promise<PeerPropertiesResponse> {
    this.logger.debug(`Exchange peer properties ...`)
    const peerProperties = {
      ...PEER_PROPERTIES,
      connection_name: this.params.connectionName ?? PEER_PROPERTIES.connection_name,
    }
    const res = await this.sendAndWait<PeerPropertiesResponse>(new PeerPropertiesRequest(peerProperties))
    if (!res.ok) {
      throw new Error(`Unable to exchange peer properties ${res.code} `)
    }
    this.logger.debug(`server properties: ${inspect(res.properties)}`)
    return res
  }

  /**
   * Send a request without waiting for a response
   *
   * Used for fire-and-forget commands like credit requests or heartbeats.
   *
   * @param cmd - The request to send
   * @returns A promise that resolves when the request is sent
   * @throws {SocketNotOpenError} If the socket is not open
   * @throws {Error} If writing to the socket fails
   */
  public send(cmd: Request): Promise<void> {
    return new Promise((res, rej) => {
      const bufferSizeParams = this.getBufferSizeParams()
      const body = cmd.toBuffer(bufferSizeParams)
      this.logger.debug(
        `Write cmd key: ${cmd.key.toString(16)} - no correlationId - data: ${inspect(body.toJSON())} length: ${
          body.byteLength
        }`
      )
      if (this.socket.readyState !== "open") {
        return rej(new SocketNotOpenError(this.connectionId))
      }

      /* Check because there is still a delivery after the consumer is closed */
      this.socket.write(body, (err) => {
        this.logger.debug(`Write COMPLETED for cmd key: ${cmd.key.toString(16)} - no correlationId - err: ${err}`)
        if (err) {
          return rej(err)
        }
        return res()
      })
    })
  }

  private incCorrelationId() {
    this.correlationId += 1
    return this.correlationId
  }

  private getBufferSizeParams(): BufferSizeParams {
    return { maxSize: this.frameMax, ...this.bufferSizeSettings }
  }

  public get maxFrameSize() {
    return this.frameMax
  }

  public get serverVersions() {
    return [...this.serverDeclaredVersions]
  }

  public get rabbitManagementVersion() {
    return this.peerProperties.version
  }

  public get isFilteringEnabled() {
    return this.filteringEnabled
  }

  public get ready() {
    return this.setupCompleted
  }

  private async auth(params: { username: string; password: string; mechanism: string }) {
    this.logger.debug(`Start authentication process ...`)
    this.logger.debug(`Start SASL handshake ...`)
    const handshakeResponse = await this.sendAndWait<SaslHandshakeResponse>(new SaslHandshakeRequest())
    this.logger.debug(`Mechanisms: ${handshakeResponse.mechanisms}`)
    if (!handshakeResponse.mechanisms.find((m) => m === params.mechanism)) {
      throw new Error(`Unable to find ${params.mechanism} mechanism in ${handshakeResponse.mechanisms}`)
    }

    this.logger.debug(`Start SASL ${params.mechanism} authentication ...`)
    const authResponse = await this.sendAndWait<SaslAuthenticateResponse>(new SaslAuthenticateRequest(params))
    this.logger.debug(`Authentication: ${authResponse.ok} - '${authResponse.data}'`)
    if (!authResponse.ok) {
      throw new Error(`Unable Authenticate -> ${authResponse.code}`)
    }

    return authResponse
  }

  private async open(params: { virtualHost: string }) {
    this.logger.debug(`Open ...`)
    if (!this.virtualHostIsValid(params.virtualHost)) {
      const errorMessage = `[ERROR]: VirtualHost '${params.virtualHost}' is not valid`
      this.logger.error(errorMessage)
      return { ok: false, error: new Error(errorMessage) }
    }
    const res = await this.sendAndWait<OpenResponse>(new OpenRequest(params))
    this.logger.debug(`Open response: ${res.ok} - '${inspect(res.properties)}'`)
    const advertisedHost = res.properties["advertised_host"] ?? ""
    const advertisedPort = parseInt(res.properties["advertised_port"] ?? "5552")
    this.serverEndpoint = { host: advertisedHost, port: advertisedPort }
    return { ok: true, response: res }
  }

  private virtualHostIsValid(virtualHost: string) {
    if (isString(virtualHost) && virtualHost.length > 0) {
      return true
    }

    return false
  }

  private async tune(heartbeatInterval: number): Promise<{ heartbeat: number }> {
    const tuneResponse = await this.waitResponse<TuneResponse>({ correlationId: -1, key: TuneResponse.key })
    this.logger.debug(`TUNE response -> ${inspect(tuneResponse)}`)
    const heartbeat = extractHeartbeatInterval(heartbeatInterval, tuneResponse)

    return new Promise((res, rej) => {
      this.frameMax = this.calculateFrameMaxSizeFrom(tuneResponse.frameMax)
      const request = new TuneRequest({ frameMax: this.frameMax, heartbeat })
      this.socket.write(request.toBuffer(), (err) => {
        this.logger.debug(`Write COMPLETED for cmd TUNE: ${inspect(tuneResponse)} - err: ${err}`)
        return err ? rej(err) : res({ heartbeat })
      })
    })
  }

  private calculateFrameMaxSizeFrom(tuneResponseFrameMax: number) {
    if (this.frameMax === DEFAULT_UNLIMITED_FRAME_MAX) return tuneResponseFrameMax
    if (tuneResponseFrameMax === DEFAULT_UNLIMITED_FRAME_MAX) return this.frameMax
    return Math.min(this.frameMax, tuneResponseFrameMax)
  }

  /**
   * Close the connection
   *
   * Stops heartbeat, sends close request, and ends the socket.
   *
   * @param params - Optional closing parameters with code and reason
   * @returns A promise that resolves when the connection is closed
   */
  public async close(params: ClosingParams = { closingCode: 0, closingReason: "" }): Promise<void> {
    this.logger.info(`Closing connection...`)
    this.logger.info(`Stopping heartbeat...`)
    this.heartbeat.stop()
    this.logger.debug(`Close...`)
    const closeResponse = await this.sendAndWait<CloseResponse>(new CloseRequest(params))
    this.logger.debug(`Close response: ${closeResponse.ok} - '${inspect(closeResponse)}'`)
    this.userManuallyClose = params.manuallyClose ?? false
    this.socket.end()
  }

  /**
   * Query the last publishing ID for a publisher reference
   *
   * Used for deduplication to get the last published sequence number for a publisher.
   *
   * @param params - Stream name and publisher reference
   * @returns A promise that resolves to the last publishing sequence number
   * @throws {Error} If the query fails
   */
  public async queryPublisherSequence(params: { stream: string; publisherRef: string }): Promise<bigint> {
    const res = await this.sendAndWait<QueryPublisherResponse>(new QueryPublisherRequest(params))
    if (!res.ok) {
      throw new Error(
        `Query Publisher Sequence command returned error with code ${res.code} - ${errorMessageOf(res.code)}`
      )
    }

    this.logger.info(
      `Sequence for stream name ${params.stream}, publisher ref ${params.publisherRef} at ${res.sequence}`
    )
    return res.sequence
  }

  /**
   * Store an offset on the server for a consumer reference
   *
   * @param params - Reference name, stream name, and offset value to store
   * @returns A promise that resolves when the offset is stored
   */
  public storeOffset(params: StoreOffsetParams): Promise<void> {
    return this.send(new StoreOffsetRequest(params))
  }

  /**
   * Query a stored offset from the server for a consumer reference
   *
   * @param params - Reference name and stream name
   * @returns A promise that resolves to the stored offset value
   * @throws {Error} If the query fails
   */
  public async queryOffset(params: QueryOffsetParams): Promise<bigint> {
    this.logger.debug(`Query Offset...`)
    const res = await this.sendAndWait<QueryOffsetResponse>(new QueryOffsetRequest(params))
    if (!res.ok) {
      throw new StreamResponseError(`Query offset command returned error with code ${res.code}`, res.code)
    }
    this.logger.debug(`Query Offset response: ${res.ok} with params: '${inspect(params)}'`)
    return res.offsetValue
  }

  /**
   * Remove a subscription from the server. A subscription that is already gone (e.g. its stream was deleted)
   * counts as removed.
   *
   * @param subscriptionId - The consumer id used when subscribing
   * @throws {StreamResponseError} If the server returns any other error code
   */
  public async unsubscribe(subscriptionId: number): Promise<void> {
    const res = await this.sendAndWait<UnsubscribeResponse>(new UnsubscribeRequest(subscriptionId))
    const alreadyGone =
      res.code === ResponseCode.SubscriptionIdDoesNotExist || res.code === ResponseCode.StreamDoesNotExist
    if (!res.ok && !alreadyGone) {
      throw new StreamResponseError(
        `Unsubscribe command returned error with code ${res.code} - ${errorMessageOf(res.code)}`,
        res.code
      )
    }
  }

  public incrRefCount() {
    ++this.refs
  }

  public decrRefCount() {
    return --this.refs
  }

  public get refCount() {
    return this.refs
  }

  public getNextPublisherId() {
    return this.publishersIdAllocator.allocate()
  }

  public freePublisherId(id: number) {
    this.publishersIdAllocator.free(id)
  }

  public getNextConsumerId() {
    return this.consumersIdAllocator.allocate()
  }

  public freeConsumerId(id: number) {
    this.consumersIdAllocator.free(id)
  }
}

export function errorMessageOf(code: number): string {
  switch (code) {
    case 0x02:
      return "Stream does not exist"
    case 0x04:
      return "Subscription ID does not exist"
    case 0x06:
      return "Stream not available"
    case 0x12:
      return "Publisher does not exist"
    default:
      return "Unknown error"
  }
}

export function connect(logger: Logger, params: ConnectionParams) {
  return Connection.connect(params, logger)
}

export function create(logger: Logger, params: ConnectionParams) {
  return Connection.create(params, logger)
}

function notifyOnceClose(
  listeners: ListenerEntry[],
  metadata: MetadataUpdateResponse,
  closeEventsEmitter: EventEmitter,
  eventName: "publisher" | "consumer"
): ListenerEntry[] {
  const [toNotify, toKeep] = partition(listeners, isSameStream(metadata))
  toNotify.forEach((l) => closeEventsEmitter.emit(`close_${eventName}_${l.extendedId}`))
  return toKeep
}

export function partition<T>(arr: T[], predicate: (t: T) => boolean): [T[], T[]] {
  const [truthy, falsy] = arr.reduce(
    (acc, t) => {
      acc[predicate(t) ? 0 : 1].push(t)
      return acc
    },
    [[], []] as [T[], T[]]
  )
  return [truthy, falsy]
}

function isSameStream({ metadataInfo }: { metadataInfo: MetadataInfo }): (e: ListenerEntry) => boolean {
  return (e) => e.stream === metadataInfo.stream
}

function buildSSLParams(ssl: SSLConnectionParams | true) {
  if (ssl === true) return DEFAULT_SSL_CONFIG

  return ssl
}
