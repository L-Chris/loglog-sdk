import { readFileSync } from "node:fs"
import { describe, expect, it } from "vitest"
import { createLogger } from "../src/index.js"
import { baseOptions, ENDPOINT, recordingFetch, WRITE_KEY } from "./helpers.js"

const sample = JSON.parse(
  readFileSync(new URL("../../examples/batch.json", import.meta.url), "utf8"),
) as Record<string, unknown>

describe("consistency with shared sample", () => {
  it("reproduces examples/batch.json with fixed clock, event ids and session", async () => {
    const timestamps = [
      Date.parse("2026-12-30T10:00:00.000Z"),
      Date.parse("2026-12-30T10:00:03.021Z"),
    ]
    const ids = [
      "3477d89e-2877-4f23-ac52-d8b1dca62bc4",
      "9f2ad8aa-8584-47fd-97cd-a215db429e02",
    ]
    let ti = 0
    let ui = 0
    const { impl, calls } = recordingFetch()
    const log = createLogger(
      baseOptions({
        sessionId: "s_71",
        now: () => timestamps[ti++]!,
        uuid: () => ids[ui++]!,
        fetch: impl,
        flushIntervalMs: 60_000,
      }),
    )

    log.setUser("u_42")
    log.info("开始保存草稿", { action: "draft.save" })
    log.error("保存草稿超时", { action: "draft.save", elapsed_ms: 3021, retryable: true })
    const report = await log.flush()
    log.close()

    expect(report).toEqual({ delivered: 2, dropped: 0, pending: 0 })
    expect(calls).toHaveLength(1)
    // Deep equality ignores key order, matching the consistency requirement.
    expect(calls[0]!.body).toEqual(sample)
    expect(calls[0]!.url).toBe(ENDPOINT)
    expect(calls[0]!.init.method).toBe("POST")
    const headers = calls[0]!.init.headers as Record<string, string>
    expect(headers["Authorization"]).toBe(`Bearer ${WRITE_KEY}`)
    expect(headers["Content-Type"]).toBe("application/json")
  })

  it("omits optional fields (release, user_id, context) when absent", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(
      baseOptions({
        release: undefined,
        sessionId: "s_anon",
        fetch: impl,
        flushIntervalMs: 60_000,
      }),
    )
    log.warn("匿名告警")
    await log.flush()
    log.close()

    expect(calls).toHaveLength(1)
    const body = calls[0]!.body
    expect(body).toEqual({
      environment: "production",
      events: [
        {
          event_id: expect.any(String),
          timestamp: expect.stringMatching(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/),
          level: "warn",
          message: "匿名告警",
          session_id: "s_anon",
        },
      ],
    })
    expect(body.events[0]).not.toHaveProperty("user_id")
    expect(body.events[0]).not.toHaveProperty("context")
  })

  it("generates UUID v4 event ids and RFC3339 UTC millisecond timestamps", async () => {
    const { impl, calls } = recordingFetch()
    const log = createLogger(baseOptions({ fetch: impl, flushIntervalMs: 60_000 }))
    log.info("检查默认生成")
    await log.flush()
    log.close()

    const event = calls[0]!.body.events[0]!
    expect(event["event_id"]).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    )
    expect(event["session_id"]).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
    )
    const ts = String(event["timestamp"])
    expect(ts).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/)
    expect(Math.abs(Date.now() - Date.parse(ts))).toBeLessThan(10_000)
  })
})