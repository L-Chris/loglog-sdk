import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { createLogger } from "../src/index.js"
import {
  baseOptions,
  deferredFetch,
  okResponse,
  recordingFetch,
  resolveAll,
  uuidSequence,
  type FetchCall,
} from "./helpers.js"

beforeEach(() => {
  vi.useFakeTimers()
})

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

function stubBrowserGlobals() {
  const windowListeners = new Map<string, Set<() => void>>()
  const documentListeners = new Map<string, Set<() => void>>()
  const win = {
    addEventListener: vi.fn((type: string, fn: () => void) => {
      if (!windowListeners.has(type)) windowListeners.set(type, new Set())
      windowListeners.get(type)!.add(fn)
    }),
    removeEventListener: vi.fn((type: string, fn: () => void) => {
      windowListeners.get(type)?.delete(fn)
    }),
  }
  const doc = {
    visibilityState: "visible" as string,
    addEventListener: vi.fn((type: string, fn: () => void) => {
      if (!documentListeners.has(type)) documentListeners.set(type, new Set())
      documentListeners.get(type)!.add(fn)
    }),
    removeEventListener: vi.fn((type: string, fn: () => void) => {
      documentListeners.get(type)?.delete(fn)
    }),
  }
  vi.stubGlobal("window", win)
  vi.stubGlobal("document", doc)
  return {
    win,
    doc,
    emitWindow: (type: string) => [...(windowListeners.get(type) ?? [])].forEach((fn) => fn()),
    emitDocument: (type: string) => [...(documentListeners.get(type) ?? [])].forEach((fn) => fn()),
    windowListenerCount: (type: string) => windowListeners.get(type)?.size ?? 0,
    documentListenerCount: (type: string) => documentListeners.get(type)?.size ?? 0,
  }
}

describe("batching and triggers", () => {
  it("sends immediately at 20 events and keeps a single batch in flight", async () => {
    const { impl, pending } = deferredFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    for (let i = 0; i < 20; i++) log.info(`事件 ${i}`)
    expect(pending).toHaveLength(1)
    expect(pending[0]!.call.body.events).toHaveLength(20)
    for (let i = 0; i < 5; i++) log.info(`追加 ${i}`)
    expect(pending).toHaveLength(1) // still only one request in flight
    pending.shift()!.resolve(okResponse(20))
    await vi.advanceTimersByTimeAsync(0)
    expect(pending).toHaveLength(1)
    expect(pending[0]!.call.body.events).toHaveLength(5)
    pending.shift()!.resolve(okResponse(5))
    const report = await log.flush()
    expect(report).toEqual({ delivered: 25, dropped: 0, pending: 0 })
    log.close()
  })

  it("sends pending events on the 2s interval", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("等待定时发送")
    expect(calls).toHaveLength(0)
    await vi.advanceTimersByTimeAsync(1999)
    expect(calls).toHaveLength(0)
    await vi.advanceTimersByTimeAsync(1)
    expect(calls).toHaveLength(1)
    log.close()
  })

  it("splits batches by UTF-8 bytes at 64 KiB for multibyte content", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    const blob = "数".repeat(2600) // 7800 UTF-8 bytes, within the 8 KiB context limit
    for (let i = 0; i < 20; i++) log.error(`多字节 ${i}`, { blob })
    const flushing = log.flush()
    await vi.advanceTimersByTimeAsync(10)
    const report = await flushing
    log.close()

    expect(report.delivered).toBe(20)
    expect(calls.length).toBeGreaterThan(1) // byte-based, not char-based
    const ids = new Set<string>()
    for (const call of calls) {
      expect(call.bytes).toBeLessThanOrEqual(64 * 1024)
      expect(call.body.events.length).toBeLessThanOrEqual(20)
      for (const event of call.body.events) ids.add(String(event["event_id"]))
    }
    expect(ids.size).toBe(20)
  })

  it("uses credentials omit and keepalive false for normal requests", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("常规请求")
    await log.flush()
    log.close()
    expect(calls[0]!.init.credentials).toBe("omit")
    expect(calls[0]!.init.keepalive).toBe(false)
  })
})

describe("retries", () => {
  it("retries network errors with the same event ids after ~1s and ~2s", async () => {
    let attempts = 0
    const { impl, calls } = recordingFetch(() => {
      attempts++
      if (attempts <= 2) throw new TypeError("network down")
      return okResponse(1)
    })
    const log = createLogger(baseOptions({ fetch: impl, random: () => 0 }))
    log.info("重试事件")
    const flushing = log.flush()
    await vi.advanceTimersByTimeAsync(999)
    expect(calls).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(calls).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(1999)
    expect(calls).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(calls).toHaveLength(3)
    const report = await flushing
    log.close()

    expect(report).toEqual({ delivered: 1, dropped: 0, pending: 0 })
    const ids = calls.map((c) => c.body.events[0]!["event_id"])
    expect(new Set(ids).size).toBe(1)
  })

  it("adds at most +20% jitter to backoff", async () => {
    let attempts = 0
    const { impl, calls } = recordingFetch(() => {
      attempts++
      if (attempts === 1) return new Response("{}", { status: 500 })
      return okResponse(1)
    })
    const log = createLogger(baseOptions({ fetch: impl, random: () => 1 }))
    log.info("抖动事件")
    const flushing = log.flush()
    await vi.advanceTimersByTimeAsync(1199)
    expect(calls).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(calls).toHaveLength(2)
    expect((await flushing).delivered).toBe(1)
    log.close()
  })

  it("waits at least Retry-After seconds on 429", async () => {
    let attempts = 0
    const { impl, calls } = recordingFetch(() => {
      attempts++
      if (attempts === 1) {
        return new Response("{}", { status: 429, headers: { "Retry-After": "3" } })
      }
      return okResponse(1)
    })
    const log = createLogger(baseOptions({ fetch: impl, random: () => 0 }))
    log.info("限流事件")
    const flushing = log.flush()
    await vi.advanceTimersByTimeAsync(2999)
    expect(calls).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(calls).toHaveLength(2)
    expect((await flushing).delivered).toBe(1)
    log.close()
  })

  it("falls back to base backoff when 429 has no Retry-After", async () => {
    let attempts = 0
    const { impl, calls } = recordingFetch(() => {
      attempts++
      if (attempts === 1) return new Response("{}", { status: 429 })
      return okResponse(1)
    })
    const log = createLogger(baseOptions({ fetch: impl, random: () => 0 }))
    log.info("无 Retry-After")
    const flushing = log.flush()
    await vi.advanceTimersByTimeAsync(999)
    expect(calls).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(calls).toHaveLength(2)
    expect((await flushing).delivered).toBe(1)
    log.close()
  })

  it.each([400, 401, 403, 404, 413])("drops the batch on %i without retry", async (status) => {
    const { impl, calls } = recordingFetch(() => new Response('{"error":"no"}', { status }))
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("被拒绝")
    log.warn("同样被拒绝")
    const report = await log.flush()
    log.close()
    expect(calls).toHaveLength(1)
    expect(report).toEqual({ delivered: 0, dropped: 2, pending: 0 })
  })

  it("drops the batch after exhausting retries on 5xx", async () => {
    const { impl, calls } = recordingFetch(() => new Response("{}", { status: 503 }))
    const log = createLogger(baseOptions({ fetch: impl, random: () => 0 }))
    log.info("持续故障")
    const flushing = log.flush()
    await vi.advanceTimersByTimeAsync(1000 + 2000)
    const report = await flushing
    log.close()
    expect(calls).toHaveLength(3)
    expect(report).toEqual({ delivered: 0, dropped: 1, pending: 0 })
  })

  it("aborts a request after 3s and retries, then drops", async () => {
    const { impl, pending } = deferredFetch() // never resolved; rejects on abort
    const log = createLogger(baseOptions({ fetch: impl, random: () => 0 }))
    log.info("超时事件")
    const flushing = log.flush({ timeoutMs: 30_000 })
    await vi.advanceTimersByTimeAsync(3000) // attempt 1 aborted
    expect(pending).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(1000) // attempt 2 starts
    expect(pending).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(3000 + 2000) // attempt 2 aborted, attempt 3 starts
    expect(pending).toHaveLength(3)
    await vi.advanceTimersByTimeAsync(3000) // attempt 3 aborted -> dropped
    const report = await flushing
    log.close()
    expect(report).toEqual({ delivered: 0, dropped: 1, pending: 0 })
  })

  it("honors maxRetries=0 (single attempt)", async () => {
    const { impl, calls } = recordingFetch(() => new Response("{}", { status: 500 }))
    const log = createLogger(baseOptions({ fetch: impl, maxRetries: 0 }))
    log.info("不重试")
    const report = await log.flush()
    log.close()
    expect(calls).toHaveLength(1)
    expect(report.dropped).toBe(1)
  })

  it("counts duplicates as delivered", async () => {
    const { impl } = recordingFetch(() => okResponse(0, 2))
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("重复一")
    log.info("重复二")
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 2, dropped: 0, pending: 0 })
  })
})

describe("user and session state", () => {
  it("rotates session on user switch and logout, snapshots at call time", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(
      baseOptions({ fetch: impl, sessionId: "s0", uuid: uuidSequence("rot") }),
    )
    log.setUser("u_1") // first login keeps session
    log.info("一")
    log.setUser("u_2") // switch rotates
    log.info("二")
    log.setUser(null) // logout rotates
    log.info("三")
    log.setUser("u_2") // anonymous -> user keeps session
    log.info("四")
    await log.flush()
    log.close()

    const events = calls.flatMap((c) => c.body.events)
    expect(events.map((e) => e["user_id"])).toEqual(["u_1", "u_2", undefined, "u_2"])
    // The uuid sequence is shared by event ids and rotated sessions:
    // rot-0 = event1 id, rot-1 = session after switch, rot-2 = event2 id,
    // rot-3 = session after logout, rot-4/rot-5 = event3/4 ids.
    expect(events.map((e) => e["session_id"])).toEqual(["s0", "rot-1", "rot-3", "rot-3"])
    expect(events.map((e) => e["event_id"])).toEqual(["rot-0", "rot-2", "rot-4", "rot-5"])
    expect(events[2]).not.toHaveProperty("user_id")
  })

  it("ignores invalid setUser values and no-op changes", async () => {
    const { impl, calls } = recordingFetch()
    const uuid = uuidSequence("rot")
    const log = createLogger(baseOptions({ fetch: impl, sessionId: "s0", uuid }))
    log.setUser("u_1")
    log.setUser("x".repeat(129)) // too long: ignored
    log.setUser("") // empty: ignored
    log.setUser("u_1") // same user: no rotation
    log.info("仍属 u_1")
    log.setUser(null)
    log.setUser(null) // already anonymous: no rotation
    log.info("匿名")
    await log.flush()
    log.close()

    const events = calls.flatMap((c) => c.body.events)
    expect(events[0]!["user_id"]).toBe("u_1")
    expect(events[0]!["session_id"]).toBe("s0")
    // rot-0 was consumed by the first event id; logout rotation got rot-1.
    expect(events[1]!["session_id"]).toBe("rot-1")
  })

  it("keeps instances independent", async () => {
    const { impl, calls } = recordingFetch()
    const a = createLogger(baseOptions({ fetch: impl, sessionId: "sa" }))
    const b = createLogger(baseOptions({ fetch: impl, sessionId: "sb" }))
    a.setUser("u_a")
    b.setUser("u_b")
    a.info("甲")
    b.info("乙")
    await a.flush()
    await b.flush()
    a.close()
    b.close()

    const events = calls.flatMap((c) => c.body.events)
    const ea = events.find((e) => e["message"] === "甲")!
    const eb = events.find((e) => e["message"] === "乙")!
    expect(ea["user_id"]).toBe("u_a")
    expect(ea["session_id"]).toBe("sa")
    expect(eb["user_id"]).toBe("u_b")
    expect(eb["session_id"]).toBe("sb")
  })
})

describe("buffer limits and flush accounting", () => {
  it("drops new events at 200 buffered (in-flight included); no event is lost from accounting", async () => {
    const { impl, pending } = deferredFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    let logged = 0
    for (let i = 0; i < 20; i++) {
      log.info(`首批 ${i}`) // goes in flight
      logged++
    }
    for (let i = 0; i < 180; i++) {
      log.info(`排队 ${i}`)
      logged++
    }
    log.info("溢出") // 201st buffered event -> dropped
    logged++
    const flushing = log.flush({ timeoutMs: 50 })
    await vi.advanceTimersByTimeAsync(50)
    const early = await flushing
    expect(early).toEqual({ delivered: 0, dropped: 1, pending: 200 })
    await resolveAll(pending)
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 200, dropped: 1, pending: 0 })
    expect(logged).toBe(report.delivered + report.dropped + report.pending)
  })

  it("flush times out with pending work and background keeps going", async () => {
    const { impl, pending } = deferredFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("慢一")
    log.info("慢二")
    const flushing = log.flush({ timeoutMs: 100 })
    await vi.advanceTimersByTimeAsync(100)
    const early = await flushing
    expect(early).toEqual({ delivered: 0, dropped: 0, pending: 2 })
    pending.shift()!.resolve(okResponse(2))
    await vi.advanceTimersByTimeAsync(0)
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 2, dropped: 0, pending: 0 })
  })

  it("accounting invariant holds across invalid, rejected and pending events", async () => {
    const { impl, pending } = deferredFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    let logged = 0
    log.info("") // invalid -> dropped
    logged++
    log.info("正常")
    logged++
    const first = log.flush()
    pending.shift()!.resolve(okResponse(1)) // delivered
    await first
    log.info("被拒")
    logged++
    const second = log.flush()
    pending.shift()!.resolve(new Response('{"error":"bad"}', { status: 400 })) // dropped
    await second
    log.info("滞留") // stays pending (fetch stalled)
    logged++
    const flushing = log.flush({ timeoutMs: 20 })
    await vi.advanceTimersByTimeAsync(20)
    const report = await flushing
    log.close()
    expect(report).toEqual({ delivered: 1, dropped: 2, pending: 1 })
    expect(logged).toBe(report.delivered + report.dropped + report.pending)
  })
})

describe("validation and privacy", () => {
  it("filters sensitive context keys before validation", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("脱敏", {
      password: "p",
      Authorization: "a",
      cookie: "c",
      token: "t",
      access_token: "at",
      "Set-Cookie": "sc",
      "X-Csrf-Token": "ct",
      action: "draft.save",
      elapsed_ms: 3021,
      retryable: true,
    })
    await log.flush()
    log.close()
    expect(calls[0]!.body.events[0]!["context"]).toEqual({
      action: "draft.save",
      elapsed_ms: 3021,
      retryable: true,
    })
  })

  it("drops invalid events individually without failing the batch", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("") // empty message
    log.info("a".repeat(4097)) // message too large
    log.info("嵌套", { nested: { a: 1 } } as never) // non-flat value
    log.info("数组", { list: [1, 2] } as never)
    log.info("空值", { nothing: null } as never)
    log.info("非有限数", { ratio: NaN })
    const tooManyKeys: Record<string, number> = {}
    for (let i = 0; i < 33; i++) tooManyKeys[`k${i}`] = i
    log.info("键过多", tooManyKeys)
    log.info("上下文过大", { blob: "x".repeat(8183) }) // 8193 bytes serialized
    log.info("有效事件")
    const report = await log.flush()
    log.close()

    expect(report).toEqual({ delivered: 1, dropped: 8, pending: 0 })
    const events = calls.flatMap((c) => c.body.events)
    expect(events).toHaveLength(1)
    expect(events[0]!["message"]).toBe("有效事件")
  })

  it("accepts message and context exactly at the byte limits", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("a".repeat(4096)) // 4096 bytes
    log.info("数".repeat(1365)) // 4095 bytes
    log.info("边界上下文", { blob: "x".repeat(8181) }) // 8192 bytes serialized (11 bytes overhead)
    const maxKeys: Record<string, number> = {}
    for (let i = 0; i < 32; i++) maxKeys[`k${i}`] = i
    log.info("32 键", maxKeys)
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 4, dropped: 0, pending: 0 })
    expect(calls.flatMap((c) => c.body.events)).toHaveLength(4)
  })

  it("rejects invalid configuration", () => {
    const bad: Array<Partial<Parameters<typeof createLogger>[0]>> = [
      { endpoint: "" },
      { writeKey: "" },
      { environment: "" },
      { environment: "e".repeat(33) },
      { release: "r".repeat(65) },
      { release: "" },
      { sessionId: "s".repeat(129) },
      { sessionId: "" },
      { batchMaxEvents: 0 },
      { batchMaxEvents: -1 },
      { batchMaxEvents: 21 },
      { batchMaxEvents: 1.5 },
      { maxBufferedEvents: 0 },
      { maxBufferedEvents: 1.5 },
      { maxBufferedEvents: 19 }, // < batchMaxEvents (20)
      { flushIntervalMs: 0 },
      { flushIntervalMs: -1 },
      { flushIntervalMs: NaN },
      { requestTimeoutMs: 0 },
      { maxRetries: -1 },
      { maxRetries: 0.5 },
      { fetch: 42 as never },
      { now: "nope" as never },
      { uuid: {} as never },
      { random: null as never },
    ]
    for (const overrides of bad) {
      expect(() => createLogger(baseOptions(overrides))).toThrowError(/^loglog:/)
    }
  })

  it("accepts valid boundary configuration", async () => {
    const { impl } = recordingFetch()
    const log = createLogger(
      baseOptions({
        fetch: impl,
        batchMaxEvents: 1,
        maxBufferedEvents: 1,
        maxRetries: 0,
        flushIntervalMs: 1,
        requestTimeoutMs: 100,
        environment: "e".repeat(32),
        release: "r".repeat(64),
      }),
    )
    log.info("边界配置")
    const report = await log.flush()
    log.close()
    expect(report.delivered).toBe(1)
  })
})

describe("page hide keeps the serial sender, counting and retries", () => {
  it("listens for pagehide on window and drains serially with keepalive", async () => {
    const globals = stubBrowserGlobals()
    const { impl, pending } = deferredFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    expect(globals.windowListenerCount("pagehide")).toBe(1)
    expect(globals.documentListenerCount("pagehide")).toBe(0)
    expect(globals.documentListenerCount("visibilitychange")).toBe(1)

    let logged = 0
    for (let i = 0; i < 25; i++) {
      log.info(`隐藏前 ${i}`)
      logged++
    }
    // The 20-event threshold already started a normal (non-keepalive) batch.
    expect(pending).toHaveLength(1)
    expect(pending[0]!.call.body.events).toHaveLength(20)
    expect(pending[0]!.call.init.keepalive).toBe(false)
    globals.emitWindow("pagehide")
    expect(pending).toHaveLength(1) // single batch in flight, not a parallel burst
    pending.shift()!.resolve(okResponse(20))
    await vi.advanceTimersByTimeAsync(0)
    // Only the next batch after pagehide uses keepalive.
    expect(pending).toHaveLength(1)
    expect(pending[0]!.call.body.events).toHaveLength(5)
    expect(pending[0]!.call.init.keepalive).toBe(true)
    expect(pending[0]!.call.init.credentials).toBe("omit")
    pending.shift()!.resolve(okResponse(5))
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 25, dropped: 0, pending: 0 })
    expect(logged).toBe(report.delivered + report.dropped + report.pending)
    expect(globals.windowListenerCount("pagehide")).toBe(0) // removed on close
  })

  it("pagehide below the threshold sends queued events immediately with keepalive", async () => {
    const globals = stubBrowserGlobals()
    const { impl, pending } = deferredFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("隐藏一")
    log.info("隐藏二")
    log.info("隐藏三")
    expect(pending).toHaveLength(0) // below threshold, nothing in flight yet
    globals.emitWindow("pagehide")
    expect(pending).toHaveLength(1)
    expect(pending[0]!.call.body.events).toHaveLength(3)
    expect(pending[0]!.call.init.keepalive).toBe(true)
    pending.shift()!.resolve(okResponse(3))
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 3, dropped: 0, pending: 0 })
  })

  it("triggers keepalive mode on visibilitychange hidden", async () => {
    const globals = stubBrowserGlobals()
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("切后台")
    globals.doc.visibilityState = "hidden"
    globals.emitDocument("visibilitychange")
    await vi.advanceTimersByTimeAsync(0)
    expect(calls).toHaveLength(1)
    expect(calls[0]!.init.keepalive).toBe(true)
    log.close()
  })

  it("restores keepalive=false when the page becomes visible again", async () => {
    const globals = stubBrowserGlobals()
    const { impl, pending } = deferredFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.info("隐藏一")
    log.info("隐藏二")
    log.info("隐藏三")
    globals.emitWindow("pagehide")
    expect(pending).toHaveLength(1)
    expect(pending[0]!.call.init.keepalive).toBe(true)
    log.info("恢复前追加一")
    log.info("恢复前追加二")
    // Page becomes visible while the keepalive batch is still in flight.
    globals.doc.visibilityState = "visible"
    globals.emitDocument("visibilitychange")
    pending.shift()!.resolve(okResponse(3))
    await vi.advanceTimersByTimeAsync(0)
    expect(pending).toHaveLength(1)
    expect(pending[0]!.call.body.events).toHaveLength(2)
    expect(pending[0]!.call.init.keepalive).toBe(false) // subsequent batches back to normal
    pending.shift()!.resolve(okResponse(2))
    const report = await log.flush()
    log.close()
    expect(report).toEqual({ delivered: 5, dropped: 0, pending: 0 })
  })

  it("keeps retrying with the same ids after pagehide", async () => {
    const globals = stubBrowserGlobals()
    let attempts = 0
    const { impl, calls } = recordingFetch(() => {
      attempts++
      if (attempts === 1) return new Response("{}", { status: 500 })
      return okResponse(1)
    })
    const log = createLogger(baseOptions({ fetch: impl, random: () => 0 }))
    log.info("隐藏后重试")
    globals.emitWindow("pagehide")
    const flushing = log.flush()
    await vi.advanceTimersByTimeAsync(1000)
    const report = await flushing
    log.close()
    expect(calls).toHaveLength(2)
    expect(calls[1]!.init.keepalive).toBe(true)
    expect(calls[0]!.body.events[0]!["event_id"]).toBe(calls[1]!.body.events[0]!["event_id"])
    expect(report).toEqual({ delivered: 1, dropped: 0, pending: 0 })
  })

  it("pagehide with an empty queue does nothing", async () => {
    const globals = stubBrowserGlobals()
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    globals.emitWindow("pagehide")
    await vi.advanceTimersByTimeAsync(5000)
    expect(calls).toHaveLength(0)
    log.close()
  })
})

describe("close", () => {
  it("stops timers, listeners and further logging", async () => {
    const globals = stubBrowserGlobals()
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl }))
    log.close()
    expect(globals.windowListenerCount("pagehide")).toBe(0)
    expect(globals.documentListenerCount("visibilitychange")).toBe(0)
    log.info("关闭后")
    await vi.advanceTimersByTimeAsync(10_000)
    expect(calls).toHaveLength(0)
    const report = await log.flush()
    expect(report).toEqual({ delivered: 0, dropped: 0, pending: 0 })
  })
})