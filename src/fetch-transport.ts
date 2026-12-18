import { AsyncLocalStorage } from "node:async_hooks";
import type { IncomingMessage } from "node:http";
import type { FetchOptions } from "./fetch-util.js";
import { log } from "./logger.js";

type FetchTransport = (url: string, options: FetchOptions) => Promise<Response>;

const transports = new AsyncLocalStorage<FetchTransport>();

export function withFetchTransport<T>(transport: FetchTransport, run: () => T): T {
    return transports.run(transport, run);
}

export function currentFetchTransport(): FetchTransport | undefined {
    return transports.getStore();
}

const traceHeader = "x-dsh-llm-trace-local";
const activeCall = Symbol.for("dsh-llm-trace.active-call");
const observer = Symbol.for("dsh-llm-trace.proxy-attempt");

export interface UpstreamObservation {
    response(response: Pick<Response, "status" | "headers">): void;
    chunk(chunk: Uint8Array): void;
    finish(state: "complete" | "incomplete" | "cancelled" | "failed"): void;
}

type StartObservation = (body: string | Buffer | undefined, traceId: string) => UpstreamObservation | undefined;
const traceScope = new AsyncLocalStorage<{ token: string; start: StartObservation }>();
const host = globalThis as typeof globalThis & {
    [activeCall]?: () => string | undefined;
    [observer]?: StartObservation;
};

async function loadTraceObserver(): Promise<StartObservation | undefined> {
    if (host[observer]) return host[observer];
    // DSH launches the HTTP proxy in a child process. Load the optional adapter
    // from the same Profile only when DSH sends a local trace ID.
    const adapterName = "dsh-llm-trace/proxy-capture";
    try {
        const adapter: { startAttempt?: StartObservation } = await import(adapterName);
        if (typeof adapter.startAttempt === "function") return adapter.startAttempt;
    } catch (error) {
        const code = (error as NodeJS.ErrnoException)?.code ?? "unknown";
        log("warn", `local upstream trace adapter failed to load (${code})`);
        return;
    }
    log("warn", "local upstream trace adapter has no startAttempt export");
}
/** Stamp a trace ID only on requests addressed to the local proxy. */
export function localTraceHeaders(target: string): Record<string, string> | undefined {
    if (!host[activeCall] || !["localhost", "127.0.0.1", "[::1]"].includes(new URL(target).hostname)) return;
    const token = host[activeCall]();
    if (token) return { [traceHeader]: token };
}

/** Remove the internal trace header before any forwarding or request logging. */
export async function withLocalTrace<T>(req: IncomingMessage, run: () => T | Promise<T>): Promise<T> {
    const token = req.headers[traceHeader];
    if (token === undefined) return run();
    delete req.headers[traceHeader];
    for (let i = req.rawHeaders.length - 2; i >= 0; i -= 2) {
        if (req.rawHeaders[i].toLowerCase() === traceHeader) req.rawHeaders.splice(i, 2);
    }
    const peer = req.socket.remoteAddress;
    if (peer !== "127.0.0.1" && peer !== "::1" && peer !== "::ffff:127.0.0.1") return run();
    if (typeof token !== "string" || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(token)) return run();
    const start = await loadTraceObserver();
    return start ? traceScope.run({ token, start }, run) : run();
}

/** Observe a direct upstream attempt without giving the recorder access to the request or stream. */
export function observeUpstream(body: RequestInit["body"]): UpstreamObservation | undefined {
    const scope = traceScope.getStore();
    if (!scope) return;
    let attempt: UpstreamObservation | undefined;
    // Observation failures must not change the transport result or expose the payload in logs.
    const safely = (run: () => void) => {
        try {
            run();
        } catch {
            log("warn", "local upstream trace observer failed");
        }
    };
    safely(() => { attempt = scope.start(typeof body === "string" ? body : Buffer.isBuffer(body) ? Buffer.from(body) : undefined, scope.token); });
    const active = attempt;
    if (!active) return;
    let finished = false;
    return {
        response: response => safely(() => {
            const headers = new Headers();
            const contentType = response.headers.get("content-type");
            if (contentType !== null) headers.set("content-type", contentType);
            active.response({ status: response.status, headers });
        }),
        chunk: chunk => { if (!finished) safely(() => active.chunk(Uint8Array.from(chunk))); },
        finish: state => {
            if (finished) return;
            finished = true;
            safely(() => active.finish(state));
        },
    };
}
