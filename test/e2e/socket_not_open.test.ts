import { use as chaiUse, expect, spy } from "chai"
import chaiAsPromised from "chai-as-promised"
import spies from "chai-spies"
import { Client, Offset, SocketNotOpenError } from "../../src"
import { Consumer } from "../../src/consumer"
import { createClient, createStreamName } from "../support/fake_data"
import { Rabbit } from "../support/rabbit"
import { eventually, password, username, wait } from "../support/util"

chaiUse(chaiAsPromised)
chaiUse(spies)

describe("socket not open", () => {
  const rabbit = new Rabbit(username, password)
  let client: Client
  let streamName: string

  beforeEach(async () => {
    client = await createClient(username, password)
    streamName = createStreamName()
    await rabbit.createStream(streamName)
  })

  afterEach(async () => {
    try {
      await client.close()
      await rabbit.deleteStream(streamName)
      await rabbit.closeAllConnections()
    } catch (e) {}
  })

  const closeConnections = async () => {
    await eventually(async () => expect(await rabbit.getConnections()).not.empty, 15000)
    await rabbit.closeAllConnections()
  }

  it("storeOffset rejects with SocketNotOpenError once the connection is lost", async () => {
    const consumer = await client.declareConsumer(
      { stream: streamName, offset: Offset.first(), consumerRef: "ref" },
      () => undefined
    )

    await closeConnections()

    await eventually(() => expect(consumer.storeOffset(1n)).to.be.rejectedWith(SocketNotOpenError))
  }).timeout(10000)

  it("a delivery completed after the connection is lost does not reject", async () => {
    const onUnhandled = spy()
    process.on("unhandledRejection", onUnhandled)
    let release: () => void = () => undefined
    const gate = new Promise<void>((r) => (release = r))
    let received = false
    let closed = false
    const publisher = await client.declarePublisher({ stream: streamName })
    await publisher.send(Buffer.from("hello"))
    await client.declareConsumer(
      { stream: streamName, offset: Offset.first(), connectionClosedListener: () => (closed = true) },
      async () => {
        received = true
        await gate
      }
    )
    await eventually(() => expect(received).true)

    await closeConnections()
    await eventually(() => expect(closed).true)
    release() // the handler ends, and the credit request hits the closed socket

    await wait(500)
    process.off("unhandledRejection", onUnhandled)
    expect(onUnhandled).not.to.have.been.called()
  }).timeout(15000)
})
