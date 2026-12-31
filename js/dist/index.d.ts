/**
 * Loglog browser SDK (MVP).
 *
 * Structured client-side logging with batched delivery over the Loglog
 * ingestion protocol v1 (`POST /v1/logs`). See ../../README.md and
 * https://github.com/BasixTech/loglog for the protocol and design rationale.
 *
 * Design points:
 * - Caller-driven logging only; no console / exception / network interception.
 * - Events are snapshotted (user, session, context) at call time.
 * - Bounded in-memory buffer; business calls never await the network.
 * - Write key is a public, append-only credential; no read access.
 */
export type Level = "debug" | "info" | "warn" | "error";
/** Flat context values allowed by protocol v1. */
export type ContextValue = string | number | boolean;
export type Context = Record<string, ContextValue>;
export interface LoggerOptions {
    /** Full ingestion URL, e.g. "https://logs.example.com/v1/logs". */
    endpoint: string;
    /** Public web write key for this project. Never put admin credentials here. */
    writeKey: string;
    /** Required, max 32 UTF-8 bytes. */
    environment: string;
    /** Optional, max 64 UTF-8 bytes. */
    release?: string;
    /** Optional session id; defaults to a fresh UUID per client instance. */
    sessionId?: string;
    /**
     * Advanced overrides (defaults in parentheses). Primarily for tests and
     * embedding; normal usage should not need them.
     */
    /** fetch implementation (globalThis.fetch). */
    fetch?: typeof globalThis.fetch;
    /** Millisecond clock (Date.now). */
    now?: () => number;
    /** UUID v4 generator (crypto.randomUUID). */
    uuid?: () => string;
    /** Random source in [0, 1) for retry jitter (Math.random). */
    random?: () => number;
    /** Periodic send interval (2000). Must be > 0. */
    flushIntervalMs?: number;
    /** Max events per batch (20). Integer in 1..20 (protocol limit). */
    batchMaxEvents?: number;
    /** Max buffered events per client, including in-flight (200). Integer >= batchMaxEvents. */
    maxBufferedEvents?: number;
    /** Per-request timeout (3000). Must be > 0. */
    requestTimeoutMs?: number;
    /** Extra retries after the first attempt (2). Integer >= 0. */
    maxRetries?: number;
}
/** Cumulative counters plus the current backlog, returned by `flush`. */
export interface FlushReport {
    /** Events the server committed, including duplicates (dedup counts as delivered). */
    delivered: number;
    /** Events dropped locally (invalid, overflow, rejected or retries exhausted). */
    dropped: number;
    /** Events still buffered or in flight right now. */
    pending: number;
}
export interface Logger {
    /**
     * Set the business user id (max 128 UTF-8 bytes), or null on logout.
     * Switching between users or logging out rotates the session id; the first
     * login from an anonymous state keeps the current session. Invalid ids are
     * ignored.
     */
    setUser(userId: string | null): void;
    debug(message: string, context?: Context): void;
    info(message: string, context?: Context): void;
    warn(message: string, context?: Context): void;
    error(message: string, context?: Context): void;
    /**
     * Try to drain the queue now; waits up to `timeoutMs` (default 5000).
     * On timeout the background sender keeps working. Never throws.
     */
    flush(options?: {
        timeoutMs?: number;
    }): Promise<FlushReport>;
    /** Stop timers and page-hide listeners. Flush before closing if needed. */
    close(): void;
}
/** Create an independent logger instance with its own user/session state. */
export declare function createLogger(options: LoggerOptions): Logger;
//# sourceMappingURL=index.d.ts.map