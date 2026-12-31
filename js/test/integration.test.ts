import { once } from "node:events"
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http"
import type { AddressInfo } from "node:net"
import { afterEach, describe, expect, it } from "vitest"
import { createLogger } from "../src/index.js"

interface Received {
  authorization: string | undefined
  contentType: string | undefined
  body: {
    environment: string
    release?: string
    events: Array<Record<string, unknown>>
  }
}

interface MockServer {
  url: string
  received: Received[]
  /** Unique events committed, deduped by event_id like the real backend. */
  committed: Array<Record<string, unknown>>
  requestCount: () => number
  close: () => Promise<void>
}

const servers: MockServer[] = []

async function startServer(options: { failFirstWith500?: boolean; expectedKey?: string } = {}): Promise<MockServer> {
  const received: Received[] = []
  const committed: Array<Record<string, unknown>> = []
  const seen = new Set<string>()
  let requests = 0
  const expectedKey = options.expectedKey ?? "integration-key"

  const server: Server = createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.method !== "POST" || req.url !== "/v1/logs") {
      res.writeHead(404, { "Content-Type": "application/json" })
      res.end('{"error":"not found"}')
      return
    }
    const chunks: Buffer[] = []
    req.on("data", (chunk: Buffer) => chunks.push(chunk))
    req.on("end", () => {
      requests++
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Received["body"]
      received.push({
        authorization: req.headers.authorization,
        contentType: req.headers["content-type"],
        body,
      })
      if (req.headers.authorization !== `Bearer ${expectedKey}`) {
        res.writeHead(401, { "Content-Type": "application/json" })
        res.end('{"error":"invalid write key"}')
        return
      }
      if (options.failFirstWith500 && requests === 1) {
        res.writeHead(500, { "Content-Type": "application/json" })
        res.end('{"error":"temporary failure"}')
        return
      }
      let accepted = 0
      let duplicates = 0
      for (const event of body.events) {
        const id = String(event["event_id"])
        if (seen.has(id)) {
          duplicates++
        } else {
          seen.add(id)
          committed.push(event)
          accepted++
        }
      }
      res.writeHead(200, { "Content-Type": "application/json" })
      res.end(JSON.stringify({ accepted, duplicates }))
    })
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  const port = (server.address() as AddressInfo).port
  const handle: MockServer = {
    url: `http://127.0.0.1:${port}/v1/logs`,
    received,
    committed,
    requestCount: () => requests,
    close: async () => {
      server.closeAllConnections()
      server.close()
      await once(server, "close")
    },
  }
  servers.push(handle)
  return handle
}

afterEach(async () => {
  while (servers.length > 0) await servers.pop()!.close()
})

describe("integration over real fetch and HTTP", () => {
  it("delivers events, retries 5xx with the same ids, dedup counts as delivered", async () => {
    const server = await startServer({ failFirstWith500: true })
    const log = createLogger({
      endpoint: server.url,
      writeKey: "integration-key",
      environment: "production",
      release: "1.0.0",
      sessionId: "s_int",
      flushIntervalMs: 50,
    })
    log.setUser("u_42")
    log.info("开始保存草稿", { action: "draft.save" })
    log.error("保存草稿超时", { action: "draft.save", elapsed_ms: 3021, retryable: true })
    log.warn("多字节消息：數數數")
    const report = await log.flush() // default 5s budget covers the ~1s retry
    log.close()

    expect(report).toEqual({ delivered: 3, dropped: 0, pending: 0 })
    expect(server.requestCount()).toBe(2) // first 500, then retry
    expect(server.committed).toHaveLength(3)
    // The retry resubmitted the same event ids; the server deduped them.
    const firstIds = server.received[0]!.body.events.map((e) => e["event_id"])
    const secondIds = server.received[1]!.body.events.map((e) => e["event_id"])
    expect(secondIds).toEqual(firstIds)
    for (const call of server.received) {
      expect(call.authorization).toBe("Bearer integration-key")
      expect(call.contentType).toBe("application/json")
      expect(call.body.environment).toBe("production")
      expect(call.body.release).toBe("1.0.0")
    }
    const messages = server.committed.map((e) => e["message"])
    expect(messages).toEqual(["开始保存草稿", "保存草稿超时", "多字节消息：數數數"])
    for (const event of server.committed) {
      expect(event["user_id"]).toBe("u_42")
      expect(event["session_id"]).toBe("s_int")
      expect(String(event["timestamp"])).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/)
    }
  }, 15_000)

  it("drops the batch on 401 without retrying", async () => {
    const server = await startServer({ expectedKey: "other-key" })
    const log = createLogger({
      endpoint: server.url,
      writeKey: "wrong-key",
      environment: "test",
      flushIntervalMs: 50,
    })
    log.info("凭据无效")
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 0, dropped: 1, pending: 0 })
    expect(server.requestCount()).toBe(1)
    expect(server.committed).toHaveLength(0)
  })

  it("keeps concurrent clients isolated on the same project", async () => {
    const server = await startServer()
    const a = createLogger({
      endpoint: server.url,
      writeKey: "integration-key",
      environment: "production",
      sessionId: "s_a",
      flushIntervalMs: 50,
    })
    const b = createLogger({
      endpoint: server.url,
      writeKey: "integration-key",
      environment: "production",
      sessionId: "s_b",
      flushIntervalMs: 50,
    })
    a.setUser("u_a")
    b.setUser("u_b")
    a.info("客户端甲")
    b.info("客户端乙")
    const [ra, rb] = await Promise.all([a.flush(), b.flush()])
    a.close()
    b.close()
    expect(ra.delivered).toBe(1)
    expect(rb.delivered).toBe(1)
    const ea = server.committed.find((e) => e["message"] === "客户端甲")!
    const eb = server.committed.find((e) => e["message"] === "客户端乙")!
    expect(ea["user_id"]).toBe("u_a")
    expect(ea["session_id"]).toBe("s_a")
    expect(eb["user_id"]).toBe("u_b")
    expect(eb["session_id"]).toBe("s_b")
  })

  it("splits large multibyte batches within 64 KiB over the wire", async () => {
    const server = await startServer()
    const log = createLogger({
      endpoint: server.url,
      writeKey: "integration-key",
      environment: "production",
      flushIntervalMs: 50,
    })
    const blob = "数".repeat(2600)
    for (let i = 0; i < 20; i++) log.error(`大消息 ${i}`, { blob })
    const report = await log.flush()
    log.close()
    expect(report.delivered).toBe(20)
    expect(server.received.length).toBeGreaterThan(1)
    expect(server.committed).toHaveLength(20)
    for (const call of server.received) {
      expect(Buffer.byteLength(JSON.stringify(call.body), "utf8")).toBeLessThanOrEqual(64 * 1024)
      expect(call.body.events.length).toBeLessThanOrEqual(20)
    }
  }, 15_000)
})