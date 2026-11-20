# RabbitMQ client for the stream protocol for Node.JS

[![Build Status](https://github.com/coders51/rabbitmq-stream-js-client/actions/workflows/main.yml/badge.svg)](https://github.com/coders51/rabbitmq-stream-js-client/actions)

## Table of Contents

- [RabbitMQ client for the stream protocol for Node.JS](#rabbitmq-client-for-the-stream-protocol-for-nodejs)
  - [Table of Contents](#table-of-contents)
  - [Overview](#overview)
  - [Installing via NPM](#installing-via-npm)
  - [Getting started](#getting-started)
  - [Usage](#usage)
    - [Connect](#connect)
    - [Connect through TLS/SSL](#connect-through-tlsssl)
    - [Basic Publish](#basic-publish)
    - [Sub Batch Entry Publishing](#sub-batch-entry-publishing)
    - [Basic Consuming](#basic-consuming)
    - [Single Active Consumer](#single-active-consumer)
    - [Clustering](#clustering)
    - [Load Balancer](#load-balancer)
    - [Super Stream](#super-stream)
      - [Routing strategies and the routing cache](#routing-strategies-and-the-routing-cache)
    - [Resuming a Super Stream Consumer](#resuming-a-super-stream-consumer)
    - [Filtering](#filtering)
    - [Mitigating connection issues](#mitigating-connection-issues)
  - [Running Examples](#running-examples)
  - [Build from source](#build-from-source)
  - [MISC](#misc)

## Overview

A client for the RabbitMQ stream protocol, written (and ready for) Typescript

## Installing via NPM

```shell
npm install rabbitmq-stream-js-client
```

## Getting started

A quick getting started

```typescript
const rabbit = require("rabbitmq-stream-js-client")

async function main() {
  const client = await rabbit.connect({
    hostname: "localhost",
    port: 5552,
    username: "rabbit",
    password: "rabbit",
    vhost: "/",
  })

  await client.close()
}

main()
  .then(() => console.log("done!"))
  .catch((res) => console.log("ERROR ", res))
```

## Usage

---

### Connect

```typescript
const client = await connect({
  hostname: "localhost",
  port: 5552,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
})

// ...

await client.close()
```

When the user calls the connect function a connection to the server is created. In the case that the user creates a publisher and a consumer,
two new connections are opened, one for publishers and one for consumers. In particular the connection for publishers is created on the leader node and not on the replicas.
If the number of connections exceeds a predefined threshold the user won't be able to create new connections.

### Connect through TLS/SSL

```typescript
const client = await connect({
  hostname: "localhost",
  port: 5552,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
  ssl: {
    key: "<client_private_key>",
    cert: "<client_certificate>",
    ca: "<ca>", // Optional
  },
})

// ...

await client.close()
```

### Basic Publish

```typescript
const client = await connect({
  hostname: "localhost",
  port: 5552,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
})

const publisher = await client.declarePublisher({
  stream: "stream-name",
  publisherRef: "my-publisher",
})

await publisher.send(Buffer.from("my message content"))

// ...

await client.close()
```

### Deduplication

If you want to make sure that a given message isn't sent more than once, you must use deduplication.
To create a publisher with deduplication, you just need to pass `publisherRef` to the `declarePublisher` function, this way RabbitMQ will detect messages with lower ids and discard them.
Note that these ids are incremental, so you have to be careful about how your application publishes the messages, as the order cannot be guaranteed in multi-threaded applications.
Note: The server does not control the publisherRef across the producers. It's the user's responsibility to guarantee that.

You can publish messages either defining a `publishingId` or not:
In the first case you call the `send` function with `publishingId` defined inside the `MessageOptions`. It's the users responsability to guarantee a valid `publishingId`.
In the latter case you just call `send` and the publisher will use the next valid `publishingId`.

```typescript
const client = await connect({
  hostname: "localhost",
  port: 5552,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
})

const deduplicationPublisher = await client.declarePublisher({
  stream: "stream-name",
  publisherRef: "my-publisher",
})

await deduplicationPublisher.send(Buffer.from("my message content"), { publishingId: 5n }) //here we are passing 5 as publishingId, the message will be sent only if the last publishingId was lower
await deduplicationPublisher.send(Buffer.from("my message content")) //here we are not passing any publishingId, the publisher will use the next valid publishingId

// ...

await client.close()
```

### Sub Batch Entry Publishing

```typescript
const client = await connect({
  hostname: "localhost",
  port: 5552,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
})

const publisher = await client.declarePublisher({
  stream: "stream-name",
  publisherRef: "my-publisher",
})

const messages = [
  { content: Buffer.from("my message content 1") },
  { content: Buffer.from("my message content 2") },
  { content: Buffer.from("my message content 3") },
  { content: Buffer.from("my message content 4") },
]

await publisher.sendSubEntries(messages)
/*
  It is also possible to specify a compression when sending sub entries of messages:
  e.g:  await publisher.sendSubEntries(messages, CompressionType.Gzip)

  The current values for the compression types are CompressionType.None or CompressionType.Gzip
*/

await client.close()
```

### Basic Consuming

```typescript
const client = await connect({
  hostname: "localhost",
  port: 5552,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
})

const consumerOptions = { stream: "stream-name", offset: Offset.next() }
/*
  When creating a consumer the offset and the stream name are mandatory parameters.
  The offset parameter can be created from one of the following functions:
    - Offset.first()        ---> Start reading from the first available offset.
    - Offset.next()         ---> Start reading from the next offset to be written.
    - Offset.last()         ---> Start reading from the last chunk of messages in the stream.
    - Offset.offset(x)      ---> Start reading from the specified offset. The parameter has to be a bigint.
    - Offset.timestamp(t)   ---> Start reading from the messages stored after the timestamp t.

  Optionally a consumer identifier can be set in the consumer option.
  It's an optional property called consumerTag.
*/

const consumer = await client.declareConsumer(consumerOptions, (message: Message) => {
  console.log(message.content) // it's a Buffer
})

// declareConsumer works even with sub batch entry publishing and compression

// ...

await client.close()
```

### Errors in a Handler

A handler must not let an error escape. The client does not catch what a handler throws or rejects with: the rest of the messages in that chunk are skipped, the chunk is never completed, and the rejection is unhandled, which can end the process (Node's default for unhandled rejections). With the default credit policy (`creditsOnChunkCompleted(1, 1)`) the credit that lets the broker send the next chunk is requested only once the whole chunk has been handled, so the consumer also stops receiving messages.

Handle errors inside the handler. In particular `consumer.storeOffset` rejects when the offset cannot be sent, for example after a lost connection, so catch it. Logging the failure and carrying on is usually right, as the offset of a later message covers this one.

```typescript
const consumer = await client.declareConsumer(
  { stream: "stream-name", offset: Offset.next(), consumerRef },
  async (message: Message) => {
    await handle(message) // handle its own errors
    await consumer
      .storeOffset(message.offset)
      .catch((error: unknown) => console.warn("Could not store the offset", error))
  }
)
```

### Single Active Consumer

It is possible to create a consumer as single active.
For the given reference only one consumer will be able to consume messages

```typescript
const consumerOptions = {
  stream: "stream-name",
  offset: Offset.next(),
  singleActive: true,
  consumerRef: "my-consumer-ref",
} // see docs for various offset types

const consumer = await client.declareConsumer(consumerOptions, (message: Message) => {
  console.log(message.content) // it's a Buffer
})
// ...
```

Optionally a single active consumer can have a callback which returns an offset that will be used once the consumer becomes active

```typescript
const consumerOptions = {
  stream: "stream-name",
  offset: Offset.next(),
  singleActive: true,
  consumerRef: "my-consumer-ref",
  consumerUpdateListener: async (consumerReference, streamName) => {
    const offset = await client.queryOffset({ reference: consumerReference, stream: streamName })
    return rabbit.Offset.offset(offset)
  },
}

// ...
```

An error thrown by this callback is caught by the client, which logs it and starts from the offset the consumer already had, so it does not need its own try/catch.

Check `example/single_active_consumer_update_example.js` for a basic usage example.

### Custom Policy

By default the client uses the `creditsOnChunkCompleted(1, 1)` policy. This policy grants that messages will be processed in order, as a new chunk will only be requested once the current chunk has been processed. It is possible to override this policy by passing `creditPolicy` to the consumer options. Be aware that modifying this policy can lead to out-of-order message processing. It also changes what happens when a handler lets an error escape (see [Errors in a Handler](#errors-in-a-handler)): with `creditsOnChunkReceived` the credit is requested before the chunk is handled, so the consumer keeps receiving chunks, but the rest of the chunk the error escaped from is still skipped.

```typescript
const consumerOptions = {
  stream: "stream-name",
  creditPolicy: creditsOnChunkReceived(2, 1),
}

await client.declareConsumer(consumerOptions, async (message: Message) => {
  console.log(message.content)
})
```

### Clustering

Every time we create a new producer or a new consumer, a new connection object is created. The underlying TCP connections can be shared among different producers and different consumers. Note however that:

- each `Client` instance has a unique connection, which is not shared in any case.
- for producers the connection is created on the node leader.
- consumers and producers do not share connections.
  For more about running the tests in a cluster follow the readme under the folder /cluster

### Load Balancer

With the load balancer, what happens is we will connect first to the AddressResolver
and then we will connect to the node through the AddressResolver.
The address resolver is going to give us a node leader for a Producer and a node
replica for the consumer, otherwise it will close the connection and retry.

```typescript
const client = await connect({
  hostname: "node0",
  port: 5562,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
  addressResolver: { enabled: true },
})

const streamName = "my-stream"
await rabbit.createStream(streamName)

await wait(200) // wait for replicas to be created

// ...

await client.close()
```

### Super Stream

It is possible to create a super stream directly through the client only if you are using the latest (3.13.0-rc) management version.

```typescript
const client = await rabbit.connect({
  hostname: "localhost",
  port: 5552,
  username: rabbitUser,
  password: rabbitPassword,
  vhost: "/",
  heartbeat: 0,
})
await client.createSuperStream({ streamName: "super-stream-example" })
await sleep(200) // Waiting for partitions to be created

// the routingKeyExtractor is only used if you do not provide a routingKey when sending a message
const routingKeyExtractor = (content, msgOptions) => msgOptions.messageProperties.messageId
const publisher = await client.declareSuperStreamPublisher({ superStream: "super-stream-example" }, routingKeyExtractor)

// send messages one at a time
await publisher.send(Buffer.from("Test message 1"), { routingKey: "1" })
await publisher.send(Buffer.from("Test message 2"), { routingKey: "2" })
await publisher.send(Buffer.from("Test message 3"), { routingKey: "3" })
await publisher.send(Buffer.from("Test message 4"), { messageProperties: { messageId: "4" } })

// or send them in a batch
await publisher.sendSubEntries([
  { content: Buffer.from("Test message 5"), routingKey: "5" },
  { content: Buffer.from("Test message 6"), routingKey: "6" },
  { content: Buffer.from("Test message 7"), routingKey: "7" },
])

await client.declareSuperStreamConsumer({ superStream: "super-stream-example" }, (message) => {
  console.log(`Received message ${message.content.toString()}`)
})

await sleep(2000)

await client.close()
```

#### Routing strategies and the routing cache

The publisher picks the partition for each message from its routing key, using one of two strategies (`routingStrategy`):

- `"hash"` (default): the partition is computed locally from a murmur32 hash of the routing key. No cache is involved.
- `"key"`: the server resolves the routing key against the super stream's binding keys. To avoid a server round trip for every message with the same routing key, the publisher caches routing key -> partition lookups.

The cache is only used with the `"key"` strategy. By default it is an in-memory LRU cache holding up to 10000 routing keys. You can tune it with `routingCacheSize`:

```typescript
const publisher = await client.declareSuperStreamPublisher({
  superStream: "super-stream-example",
  routingStrategy: "key",
  routingCacheSize: 500, // keep at most 500 routing keys, evicting the least recently used
})
```

| `routingCacheSize` | Behavior                                                  |
| ------------------ | --------------------------------------------------------- |
| positive number    | LRU cache holding at most that many keys (default: 10000) |
| `0`                | cache disabled: the server is queried for every message   |
| `Infinity`         | unbounded: entries are never evicted                      |
| negative or `NaN`  | throws a `RangeError`                                     |

Fractional sizes are rounded down (so a size below 1 disables the cache). Beware that `Infinity` lets the cache grow unbounded with the number of distinct routing keys.

To use your own cache (for example one with expiration), pass a `routingCache` implementing the exported `SimpleStringCache` interface (`get` and `set`). When provided, it replaces the built-in cache and `routingCacheSize` is ignored. Cache keys have the form `<superStream>:<routingKey>`, so a single cache can safely be shared by publishers of different super streams.

For example, using the [lru-cache](https://www.npmjs.com/package/lru-cache) package to expire entries after a minute:

```typescript
import { LRUCache } from "lru-cache"

const publisher = await client.declareSuperStreamPublisher({
  superStream: "super-stream-example",
  routingStrategy: "key",
  routingCache: new LRUCache<string, string>({ max: 1000, ttl: 60_000 }),
})
```

A runnable example of both options is in [example/src/superstream_routing_cache_example.js](example/src/superstream_routing_cache_example.js).

### Consumer Active Status

The broker can give a stream to another consumer with the same `consumerRef` while this consumer is still handling a message: when a consumer joins a super stream consumer group the broker spreads the partitions across the group, and when a connection is lost the broker hands over what it consumed.

- `consumer.isActive()` is true when:
  - a consumer is not a single active consumer, or
  - the broker has assigned the stream to the consumer
- `consumer.isActive()` is false when:
  - the broker gave the stream to another consumer, or
  - the connection was lost, or
  - the consumer is closed
- A consumer can be reactivated when:
  - the broker re-assigns this consumer, or
  - after a `client.restart()`
- `consumer.deactivatedSignal` is an `AbortSignal` that aborts when the consumer is deactivated. A new one is created when the consumer becomes active later, so a signal read earlier stays aborted. A handler that is already running should read it once per message and check it during retries and before storing the offset.
- An inactive consumer is not handed any more messages, including the rest of a chunk it already received. The library does not interrupt a handler that is already running, and it does not stop an inactive consumer from storing offsets. Checking is up to that handler: an inactive consumer that stores an offset can overwrite the offset stored by the consumer that took over.
- A handler must not let an error escape, including a failed `storeOffset`: see [Errors in a Handler](#errors-in-a-handler).

```typescript
const consumerRef = "my-consumer"

await client.declareSuperStreamConsumer(
  { superStream: "super-stream-example", consumerRef },
  async (message, consumer) => {
    const signal = consumer.deactivatedSignal // for the whole time this message is handled
    while (!(await tryToHandle(message))) {
      await sleep(1000)
      if (signal.aborted) return // another consumer has the partition: it handles this message now
    }
    if (signal.aborted) return // do not overwrite the offset of the consumer that took over
    await consumer.storeOffset(message.offset).catch((error: unknown) => {
      console.warn("Could not store the offset", error) // the offset of a later message covers this one
    })
  }
)
```

### Resuming a Super Stream Consumer

`resolveStartOffset` works out where a consumer should start reading. It asks the server for the offset stored under the consumer reference and returns the offset right after it. If nothing is stored yet, it returns the default offset you give it.

```typescript
resolveStartOffset(client: Client, defaultOffset: Offset, consumerRef: string, stream: string): Promise<Offset>
```

- `stream` is the name of a **partition** stream (for example `super-stream-example-0`), not the name of the super stream. Offsets are stored per partition stream.
- A stored offset of `n` gives `Offset.offset(n + 1n)`, so the last processed message is not delivered again.
- If the server has no stored offset for the reference (`NoOffset`), `defaultOffset` is returned.
- Any other error is rethrown.

Do not call it before declaring the consumer. Pass it to the `consumerUpdateListener` parameter of `declareSuperStreamConsumer`. The listener is called for every partition, when that partition's consumer becomes active, with the consumer reference and the partition stream name, so each partition resumes from its own stored offset.

```typescript
const consumerRef = "my-consumer"

await client.declareSuperStreamConsumer(
  {
    superStream: "super-stream-example",
    consumerRef,
    consumerUpdateListener: (ref, partition) => resolveStartOffset(client, Offset.first(), ref, partition),
  },
  async (message, consumer) => {
    console.log(`Received message ${message.content.toString()}`)
    await consumer.storeOffset(message.offset) // makes the next run resume after this message
  }
)
```

Notes:

- Offsets are only stored if the consumer calls `storeOffset`, and the `consumerRef` must be the same between runs.
- Super stream consumers are single active consumers, which is why the listener is called when a partition's consumer becomes active.

A runnable version is in `example/src/superstream_resume_example.js`.

### Filtering

It is possible to tag messages while publishing and filter them on both the broker side and client side

```typescript
const client = await connect({
  hostname: "localhost",
  port: 5552,
  username: "rabbit",
  password: "rabbit",
  vhost: "/",
})

const publisher = await client.declarePublisher(
  { stream: streamName, publisherRef: `my-publisher-${randomUUID()}` },
  (msg) => msg.applicationProperties!["test"].toString() // Tags the message
)
const message1 = "test1"
const message2 = "test2"
const message3 = "test3"
const applicationProperties1 = { test: "A" }
const applicationProperties2 = { test: "B" }

await publisher.send(Buffer.from(message1), { applicationProperties: applicationProperties1 })
await publisher.send(Buffer.from(message2), { applicationProperties: applicationProperties1 })
await publisher.send(Buffer.from(message3), { applicationProperties: applicationProperties2 })

await client.declareConsumer(
  {
    stream: streamName,
    offset: Offset.first(),
    // Filter option for the consumer
    filter: {
      values: ["A", "B"],
      postFilterFunc: (msg) => msg.applicationProperties!["test"] === "A",
      matchUnfiltered: true,
    },
  },
  (msg) => filteredMsg.push(msg.content.toString("utf-8"))
)

await sleep(2000)

await client.close()
```

### Mitigating connection issues

The library exposes some utility functions and properties that can help in building a more robust client application. One simple use case that is addressed in one of the examples (`example/autoreconnect_example.js`) shows how to build a client application that can handle simple network issues like a temporary disconnection. In this scenario we are _not_ dealing with a complex broker-side service disruption or a cluster reorganization; in particular, we assume that the stream topology and the node host names do not change.

The approach can be simply summed up as: register a `connection_closed` listener when instantiating a `Client` object, and then call the `client.restart().then(...)` method in its body.

```typescript
const connectionClosedCallback = () => {
  logger.info(`In connection closed event...`)
  client
    .restart()
    .then(() => {
      logger.info(`Connections restarted!`)
    })
    .catch((reason) => {
      logger.warn(`Could not reconnect to Rabbit! ${reason}`)
    })
}

client = await rabbit.connect({
  //...
  listeners: { connection_closed: connectionClosedCallback },
  //...
})
```

There are various considerations to keep in mind when building a client application around these features:

- this `connection_closed` callback is registered on the event of the TCP socket used by the `Client` object instance. This callback cannot be an `async` function, so we need to use `then(...).catch(...)` to deal with the outcome of the restart attempt.
- clients, producers and consumers expose a utility function `getConnectionInfo()` that returns information about the state of the underlying TCP socket and the logical connection to the broker. In particular, the `ready` field indicates if the handshake with the broker completed correctly.
- consider using the outbox pattern when sending messages to the broker.
- some form of deduplication should be implementend in the client application when receiving messages: the use of offsets when defining consumer instances does not avoid the possibility of receiving messages multiple times.

See the comments and the implemenation in `example/autoreconnect_example.js` for a more in-depth view.

## Running Examples

the folder /example contains a project that shows some examples on how to use the lib, to run it follow this steps

move to the example folder and install the dependencies

```shell
cd example
npm i
```

run the make command to launch a rabbit instance already stream enabled

```shell
make rabbitmq-test
```

add this line to your host file (on linux `/etc/hosts`) to correctly resolve rabbitmq

```shell
127.0.0.1       rabbitmq
```

then launch the examples

```shell
npm start
```

## Build from source

Build:

```shell
npm run build
```

Test:

```shell
make rabbitmq-test
RABBIT_MQ_TEST_NODES=rabbitmq:5552 npm run test
```

Check everything:

```shell
npm run check
```

## MISC

<https://github.com/rabbitmq/rabbitmq-server/blob/master/deps/rabbitmq_stream/docs/PROTOCOL.adoc>
