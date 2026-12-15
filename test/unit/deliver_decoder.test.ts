import { expect } from "chai"
import { amqpEncode } from "../../src/amqp10/encoder"
import { Compression, CompressionType, GzipCompression, NoneCompression } from "../../src/compression"
import { Message } from "../../src/publisher"
import { BufferDataWriter } from "../../src/requests/buffer_data_writer"
import { ResponseDecoder } from "../../src/response_decoder"
import { DeliverResponse } from "../../src/responses/deliver_response"
import { DeliverResponseV2 } from "../../src/responses/deliver_response_v2"
import { createConsoleLog } from "../support/util"

type Entry = { type: "simple"; content: string } | { type: "sub"; contents: string[]; compression: Compression }

const chunkTimestamp = 1765800000123n
const chunkFirstOffset = 42n

describe("ResponseDecoder - deliver", () => {
  const getCompressionBy = (type: CompressionType) =>
    type === CompressionType.Gzip ? GzipCompression.create() : NoneCompression.create()

  for (const version of [1, 2]) {
    describe(`deliver v${version}`, () => {
      it("sets the chunk timestamp, chunk first offset and offset on plain entries", () => {
        const messages = decodeDeliver(version, [
          { type: "simple", content: "a" },
          { type: "simple", content: "b" },
        ])

        expect(messages.map((m) => m.content.toString())).eql(["a", "b"])
        expect(messages.map((m) => m.offset)).eql([42n, 43n])
        expect(messages.map((m) => m.chunkTimestamp)).eql([chunkTimestamp, chunkTimestamp])
        expect(messages.map((m) => m.chunkFirstOffset)).eql([chunkFirstOffset, chunkFirstOffset])
      })

      it("sets the chunk timestamp, chunk first offset and offset on uncompressed sub-entries", () => {
        const messages = decodeDeliver(version, [
          { type: "sub", contents: ["a", "b", "c"], compression: NoneCompression.create() },
        ])

        expect(messages.map((m) => m.content.toString())).eql(["a", "b", "c"])
        expect(messages.map((m) => m.offset)).eql([42n, 43n, 44n])
        expect(messages.every((m) => m.chunkTimestamp === chunkTimestamp)).eql(true)
        expect(messages.every((m) => m.chunkFirstOffset === chunkFirstOffset)).eql(true)
      })

      it("sets the chunk timestamp, chunk first offset and offset on compressed sub-entries", () => {
        const messages = decodeDeliver(version, [
          { type: "sub", contents: ["a", "b"], compression: GzipCompression.create() },
          { type: "sub", contents: ["c", "d"], compression: GzipCompression.create() },
        ])

        expect(messages.map((m) => m.content.toString())).eql(["a", "b", "c", "d"])
        expect(messages.map((m) => m.offset)).eql([42n, 43n, 44n, 45n])
        expect(messages.every((m) => m.chunkTimestamp === chunkTimestamp)).eql(true)
        expect(messages.every((m) => m.chunkFirstOffset === chunkFirstOffset)).eql(true)
      })
    })
  }

  function decodeDeliver(version: number, entries: Entry[]): Message[] {
    const delivered: Message[] = []
    const decoder = new ResponseDecoder(() => undefined, createConsoleLog())
    decoder.on("deliverV1", (response: DeliverResponse) => delivered.push(...response.messages))
    decoder.on("deliverV2", (response: DeliverResponseV2) => delivered.push(...response.messages))

    decoder.add(createDeliverFrame(version, entries), getCompressionBy)

    return delivered
  }
})

function createDeliverFrame(version: number, entries: Entry[]): Buffer {
  const data = newWriter(0)
  for (const entry of entries) {
    if (entry.type === "simple") {
      amqpEncode(data, { content: Buffer.from(entry.content) })
    } else {
      const records = newWriter(0)
      entry.contents.forEach((c) => amqpEncode(records, { content: Buffer.from(c) }))
      const uncompressed = records.toBuffer()
      const compressed = entry.compression.compress(uncompressed)
      data.writeUInt8(0x80 | (entry.compression.getType() << 4))
      data.writeUInt16(entry.contents.length)
      data.writeUInt32(uncompressed.length)
      data.writeUInt32(compressed.length)
      data.writeData(compressed)
    }
  }
  const chunkData = data.toBuffer()
  const numRecords = entries.reduce((sum, e) => sum + (e.type === "simple" ? 1 : e.contents.length), 0)

  const frame = newWriter(4)
  frame.writeUInt16(DeliverResponse.key)
  frame.writeUInt16(version)
  frame.writeUInt8(7) // subscription id
  if (version === 2) frame.writeUInt64(0n) // committed chunk id
  frame.writeInt8(1) // magic version
  frame.writeInt8(0) // chunk type
  frame.writeUInt16(entries.length)
  frame.writeUInt32(numRecords)
  frame.writeInt64(chunkTimestamp)
  frame.writeUInt64(1n) // epoch
  frame.writeUInt64(chunkFirstOffset)
  frame.writeInt32(0) // crc
  frame.writeUInt32(chunkData.length)
  frame.writeUInt32(0) // trailer length
  frame.writeUInt32(0) // reserved
  frame.writeData(chunkData)
  frame.writePrefixSize()
  return frame.toBuffer()
}

function newWriter(prefix: number) {
  const size = 65536
  return new BufferDataWriter(Buffer.alloc(size), prefix, { maxSize: size })
}
