import { vi } from "vitest"
import type { LoggerOptions } from "../src/index.js"

export const ENDPOINT = "https://log.example.com/v1/logs"
export const WRITE_KEY = "web_test_key"

export function baseOptions(overrides: Partial<LoggerOptions> = {}): LoggerOptions {
  return {
    endpoint: ENDPOINT,
    writeKey: WRITE_KEY,
    environment: "production",
    release: "1.0.0",
    ...overrides,
  }
}

export function okResponse(accepted: number, duplicates = 0): Response {
  return new Response(JSON.stringify({ accepted, duplicates }), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  })
}

export interface FetchCall {
  url: string
  init: RequestInit
  body: {
    environment: string
    release?: string
    events: Array<Record<string, unknown>>
  }
  bytes: number
}

const encoder = new TextEncoder()

function toCall(url: unknown, init: RequestInit): FetchCall {
  return {
    url: String(url),
    init,
    body: JSON.parse(String(init.body)),
    bytes: encoder.encode(String(init.body)).length,
  }
}

/** Fetch mock that records calls; default handler accepts whole batches. */
export function recordingFetch(
  handler?: (call: FetchCall, index: number) => Promise<Response> | Response,
) {
  const calls: FetchCall[] = []
  const impl = vi.fn(async (url: unknown, init?: RequestInit) => {
    const call = toCall(url, init ?? {})
    calls.push(call)
    if (handler) return handler(call, calls.length - 1)
    return okResponse(call.body.events.length)
  })
  return { impl: impl as unknown as typeof globalThis.fetch, calls }
}

export interface PendingFetch {
  call: FetchCall
  resolve: (response: Response) => void
  reject: (error: unknown) => void
}

/** Fetch mock whose responses are controlled manually; honors AbortSignal. */
export function deferredFetch() {
  const pending: PendingFetch[] = []
  const impl = vi.fn((url: unknown, init?: RequestInit) => {
    const call = toCall(url, init ?? {})
    return new Promise<Response>((resolve, reject) => {
      pending.push({ call, resolve, reject })
      init?.signal?.addEventListener("abort", () => {
        reject(new DOMException("The operation was aborted.", "AbortError"))
      })
    })
  })
  return { impl: impl as unknown as typeof globalThis.fetch, pending }
}

/** Resolve every pending request, accepting its full batch. */
export async function resolveAll(pending: PendingFetch[]): Promise<void> {
  while (pending.length > 0) {
    const entry = pending.shift()!
    entry.resolve(okResponse(entry.call.body.events.length))
    // Let the full promise chain settle (post -> retries -> finally -> pump
    // -> next fetch) so the next pending entry appears before we continue.
    for (let i = 0; i < 10; i++) await Promise.resolve()
  }
}

export function uuidSequence(prefix: string): () => string {
  let n = 0
  return () => `${prefix}-${n++}`
}