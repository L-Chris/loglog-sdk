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
const MAX_BATCH_BYTES = 64 * 1024;
const MAX_MESSAGE_BYTES = 4 * 1024;
const MAX_ID_BYTES = 128;
const MAX_CONTEXT_KEYS = 32;
const MAX_CONTEXT_BYTES = 8 * 1024;
const MAX_ENVIRONMENT_BYTES = 32;
const MAX_RELEASE_BYTES = 64;
const DEFAULT_FLUSH_INTERVAL_MS = 2000;
const DEFAULT_BATCH_MAX_EVENTS = 20;
const MAX_BUFFERED_EVENTS = 200;
const DEFAULT_REQUEST_TIMEOUT_MS = 3000;
const DEFAULT_MAX_RETRIES = 2;
const DEFAULT_FLUSH_TIMEOUT_MS = 5000;
const RETRY_BASE_DELAYS_MS = [1000, 2000];
/** Jitter adds up to +20% of the base delay. */
const RETRY_JITTER_FRACTION = 0.2;
const SENSITIVE_KEY_PATTERN = /password|authorization|cookie|token/i;
const encoder = new TextEncoder();
function utf8Bytes(value) {
    return encoder.encode(value).length;
}
function isNonEmptyString(value) {
    return typeof value === "string" && value.length > 0;
}
function defaultUuid() {
    const c = globalThis.crypto;
    if (typeof c?.randomUUID === "function")
        return c.randomUUID();
    const bytes = new Uint8Array(16);
    if (typeof c?.getRandomValues === "function") {
        c.getRandomValues(bytes);
    }
    else {
        for (let i = 0; i < 16; i++)
            bytes[i] = Math.floor(Math.random() * 256);
    }
    bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x40;
    bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;
    const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
/** Filter sensitive keys first, then validate shape / limits. null = invalid. */
function sanitizeContext(context) {
    if (typeof context !== "object" || context === null || Array.isArray(context))
        return null;
    const out = {};
    for (const [key, value] of Object.entries(context)) {
        if (SENSITIVE_KEY_PATTERN.test(key))
            continue;
        if (typeof value === "string" || typeof value === "boolean") {
            out[key] = value;
        }
        else if (typeof value === "number" && Number.isFinite(value)) {
            out[key] = value;
        }
        else {
            return null;
        }
    }
    if (Object.keys(out).length > MAX_CONTEXT_KEYS)
        return null;
    if (utf8Bytes(JSON.stringify(out)) > MAX_CONTEXT_BYTES)
        return null;
    return out;
}
function isValidId(value) {
    return isNonEmptyString(value) && utf8Bytes(value) <= MAX_ID_BYTES;
}
class LoglogClient {
    endpoint;
    writeKey;
    environment;
    release;
    fetchImpl;
    now;
    uuid;
    random;
    flushIntervalMs;
    batchMaxEvents;
    maxBufferedEvents;
    requestTimeoutMs;
    maxRetries;
    user = null;
    session;
    queue = [];
    inFlight = null;
    sending = false;
    closed = false;
    keepalive = false;
    delivered = 0;
    dropped = 0;
    timer;
    waiters = [];
    onPageHide = null;
    onVisibilityChange = null;
    constructor(options) {
        if (!isNonEmptyString(options.endpoint))
            throw new Error("loglog: endpoint is required");
        if (!isNonEmptyString(options.writeKey))
            throw new Error("loglog: writeKey is required");
        if (!isNonEmptyString(options.environment) || utf8Bytes(options.environment) > MAX_ENVIRONMENT_BYTES) {
            throw new Error("loglog: environment is required and must be at most 32 bytes");
        }
        if (options.release !== undefined && (!isNonEmptyString(options.release) || utf8Bytes(options.release) > MAX_RELEASE_BYTES)) {
            throw new Error("loglog: release must be a non-empty string of at most 64 bytes");
        }
        if (options.sessionId !== undefined && !isValidId(options.sessionId)) {
            throw new Error("loglog: sessionId must be a non-empty string of at most 128 bytes");
        }
        for (const key of ["fetch", "now", "uuid", "random"]) {
            if (options[key] !== undefined && typeof options[key] !== "function") {
                throw new Error(`loglog: ${key} must be a function`);
            }
        }
        const batchMaxEvents = options.batchMaxEvents ?? DEFAULT_BATCH_MAX_EVENTS;
        if (!Number.isInteger(batchMaxEvents) || batchMaxEvents < 1 || batchMaxEvents > DEFAULT_BATCH_MAX_EVENTS) {
            throw new Error("loglog: batchMaxEvents must be an integer in 1..20 (protocol limit)");
        }
        const maxBufferedEvents = options.maxBufferedEvents ?? MAX_BUFFERED_EVENTS;
        if (!Number.isInteger(maxBufferedEvents) || maxBufferedEvents < batchMaxEvents) {
            throw new Error("loglog: maxBufferedEvents must be an integer >= batchMaxEvents");
        }
        const flushIntervalMs = options.flushIntervalMs ?? DEFAULT_FLUSH_INTERVAL_MS;
        if (!Number.isFinite(flushIntervalMs) || flushIntervalMs <= 0) {
            throw new Error("loglog: flushIntervalMs must be a positive number");
        }
        const requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
        if (!Number.isFinite(requestTimeoutMs) || requestTimeoutMs <= 0) {
            throw new Error("loglog: requestTimeoutMs must be a positive number");
        }
        const maxRetries = options.maxRetries ?? DEFAULT_MAX_RETRIES;
        if (!Number.isInteger(maxRetries) || maxRetries < 0) {
            throw new Error("loglog: maxRetries must be an integer >= 0");
        }
        const fetchImpl = options.fetch ?? globalThis.fetch?.bind(globalThis);
        if (typeof fetchImpl !== "function")
            throw new Error("loglog: fetch is not available");
        this.endpoint = options.endpoint;
        this.writeKey = options.writeKey;
        this.environment = options.environment;
        this.release = options.release;
        this.fetchImpl = fetchImpl;
        this.now = options.now ?? Date.now;
        this.uuid = options.uuid ?? defaultUuid;
        this.random = options.random ?? Math.random;
        this.flushIntervalMs = flushIntervalMs;
        this.batchMaxEvents = batchMaxEvents;
        this.maxBufferedEvents = maxBufferedEvents;
        this.requestTimeoutMs = requestTimeoutMs;
        this.maxRetries = maxRetries;
        this.session = options.sessionId ?? this.uuid();
        this.timer = setInterval(() => this.pump(), this.flushIntervalMs);
        // pagehide is fired at Window; visibilitychange at Document. Both switch
        // the normal sender into keepalive mode instead of bypassing it.
        if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
            this.onPageHide = () => this.enterKeepaliveMode();
            window.addEventListener("pagehide", this.onPageHide);
        }
        if (typeof document !== "undefined" && typeof document.addEventListener === "function") {
            this.onVisibilityChange = () => {
                if (document.visibilityState === "hidden") {
                    this.enterKeepaliveMode();
                }
                else if (document.visibilityState === "visible") {
                    // Back to normal fetch so later requests are not bound by the
                    // browser-wide keepalive quota. In-flight requests keep their flag.
                    this.keepalive = false;
                }
            };
            document.addEventListener("visibilitychange", this.onVisibilityChange);
        }
    }
    setUser(userId) {
        if (this.closed)
            return;
        if (userId !== null && !isValidId(userId))
            return;
        if (userId === this.user)
            return;
        // Rotate when switching away from a logged-in user (switch or logout).
        // First login from anonymous keeps the current session.
        if (this.user !== null)
            this.session = this.uuid();
        this.user = userId;
    }
    debug(message, context) {
        this.log("debug", message, context);
    }
    info(message, context) {
        this.log("info", message, context);
    }
    warn(message, context) {
        this.log("warn", message, context);
    }
    error(message, context) {
        this.log("error", message, context);
    }
    async flush(options) {
        const timeoutMs = options?.timeoutMs ?? DEFAULT_FLUSH_TIMEOUT_MS;
        this.pump();
        await this.waitForDrain(timeoutMs);
        return this.report();
    }
    close() {
        if (this.closed)
            return;
        this.closed = true;
        clearInterval(this.timer);
        if (typeof window !== "undefined" && typeof window.removeEventListener === "function") {
            if (this.onPageHide)
                window.removeEventListener("pagehide", this.onPageHide);
        }
        if (typeof document !== "undefined" && typeof document.removeEventListener === "function") {
            if (this.onVisibilityChange)
                document.removeEventListener("visibilitychange", this.onVisibilityChange);
        }
    }
    report() {
        return {
            delivered: this.delivered,
            dropped: this.dropped,
            pending: this.queue.length + (this.inFlight?.length ?? 0),
        };
    }
    log(level, message, context) {
        if (this.closed)
            return;
        if (this.queue.length + (this.inFlight?.length ?? 0) >= this.maxBufferedEvents) {
            this.dropped++;
            return;
        }
        if (!isNonEmptyString(message) || utf8Bytes(message) > MAX_MESSAGE_BYTES) {
            this.dropped++;
            return;
        }
        let sanitized;
        if (context !== undefined) {
            const result = sanitizeContext(context);
            if (result === null) {
                this.dropped++;
                return;
            }
            sanitized = result;
        }
        const event = {
            event_id: this.uuid(),
            timestamp: new Date(this.now()).toISOString(),
            level,
            message,
            ...(this.user !== null ? { user_id: this.user } : {}),
            session_id: this.session,
            ...(sanitized !== undefined ? { context: sanitized } : {}),
        };
        this.queue.push(event);
        if (this.queue.length >= this.batchMaxEvents)
            this.pump();
    }
    serialize(events) {
        return JSON.stringify({
            environment: this.environment,
            ...(this.release !== undefined ? { release: this.release } : {}),
            events,
        });
    }
    /** Take up to batchMaxEvents events whose serialized batch fits 64 KiB. */
    takeBatch() {
        for (;;) {
            if (this.queue.length === 0)
                return [];
            let count = Math.min(this.batchMaxEvents, this.queue.length);
            while (count > 1 && utf8Bytes(this.serialize(this.queue.slice(0, count))) > MAX_BATCH_BYTES) {
                count--;
            }
            const events = this.queue.slice(0, count);
            if (utf8Bytes(this.serialize(events)) > MAX_BATCH_BYTES) {
                // A single event that cannot fit any batch (should not happen after
                // validation); drop it individually and keep packing.
                this.queue.shift();
                this.dropped++;
                continue;
            }
            this.queue.splice(0, count);
            return events;
        }
    }
    pump() {
        if (this.sending || this.closed || this.queue.length === 0)
            return;
        const batch = this.takeBatch();
        if (batch.length === 0)
            return;
        this.sending = true;
        this.inFlight = batch;
        void this.sendWithRetries(batch)
            .catch(() => {
            // Never let SDK-internal errors escape or recurse into logging.
            this.dropped += batch.length;
        })
            .finally(() => {
            this.inFlight = null;
            this.sending = false;
            this.notifyWaiters();
            this.pump();
        });
    }
    async sendWithRetries(batch) {
        const body = this.serialize(batch);
        let delayMs = 0;
        for (let attempt = 0; attempt <= this.maxRetries; attempt++) {
            if (attempt > 0)
                await sleep(delayMs);
            const result = await this.post(body, batch.length);
            if (result.kind === "ok") {
                this.delivered += result.accepted + result.duplicates;
                return;
            }
            if (result.kind === "drop") {
                this.dropped += batch.length;
                return;
            }
            if (attempt === this.maxRetries) {
                this.dropped += batch.length;
                return;
            }
            const base = RETRY_BASE_DELAYS_MS[Math.min(attempt, RETRY_BASE_DELAYS_MS.length - 1)] ?? 2000;
            delayMs = base + this.random() * base * RETRY_JITTER_FRACTION;
            if (result.retryAfterMs !== undefined)
                delayMs = Math.max(delayMs, result.retryAfterMs);
        }
    }
    async post(body, eventCount) {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), this.requestTimeoutMs);
        try {
            const response = await this.fetchImpl(this.endpoint, {
                method: "POST",
                headers: {
                    "Content-Type": "application/json",
                    Authorization: `Bearer ${this.writeKey}`,
                },
                body,
                signal: controller.signal,
                // The ingestion endpoint never uses cookies.
                credentials: "omit",
                keepalive: this.keepalive,
            });
            if (response.status === 200) {
                let accepted = eventCount;
                let duplicates = 0;
                try {
                    const data = (await response.json());
                    if (typeof data?.accepted === "number" && typeof data?.duplicates === "number") {
                        accepted = data.accepted;
                        duplicates = data.duplicates;
                    }
                }
                catch {
                    // Fall back to the batch size when the body is unreadable.
                }
                return { kind: "ok", accepted, duplicates };
            }
            if (response.status === 429) {
                const header = response.headers.get("Retry-After");
                const seconds = header === null ? NaN : Number(header);
                const retryAfterMs = Number.isFinite(seconds) && seconds >= 0 ? seconds * 1000 : undefined;
                return { kind: "retry", retryAfterMs };
            }
            if (response.status >= 500)
                return { kind: "retry" };
            return { kind: "drop" };
        }
        catch {
            // Network error, timeout or abort: retryable.
            return { kind: "retry" };
        }
        finally {
            clearTimeout(timer);
        }
    }
    /**
     * Page hide / visibility hidden: keep using the single-batch serial sender
     * (same counting and retries), only switching fetch to keepalive so the
     * browser may finish requests after the page goes away. Delivery is still
     * best-effort; nothing is removed from the buffer without a server answer.
     */
    enterKeepaliveMode() {
        if (this.closed)
            return;
        this.keepalive = true;
        this.pump();
    }
    isDrained() {
        return this.queue.length === 0 && !this.sending;
    }
    waitForDrain(timeoutMs) {
        if (this.isDrained())
            return Promise.resolve();
        return new Promise((resolve) => {
            const timer = setTimeout(() => {
                const index = this.waiters.indexOf(waiter);
                if (index >= 0)
                    this.waiters.splice(index, 1);
                resolve();
            }, timeoutMs);
            const waiter = () => {
                clearTimeout(timer);
                resolve();
            };
            this.waiters.push(waiter);
        });
    }
    notifyWaiters() {
        if (!this.isDrained())
            return;
        const waiters = this.waiters.splice(0);
        for (const waiter of waiters)
            waiter();
    }
}
function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
/** Create an independent logger instance with its own user/session state. */
export function createLogger(options) {
    return new LoglogClient(options);
}
//# sourceMappingURL=index.js.map