import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import test from "node:test";
import { localTraceHeaders, withLocalTrace } from "../src/fetch-transport.ts";
import { fetchWithTimeout } from "../src/fetch-util.ts";

test("the local trace sees the final HTTP body without forwarding the trace header", async t => {
    const activeCall = Symbol.for("dsh-llm-trace.active-call");
    const observer = Symbol.for("dsh-llm-trace.proxy-attempt");
    const hooks = globalThis as typeof globalThis & Record<symbol, unknown>;
    const token = "12345678-1234-1234-1234-123456789abc";
    const finalBody = '{"messages":["compressed"]}';
    const received: string[] = [];
    const events: unknown[] = [];
    const server = http.createServer((req, res) => {
        if (req.url === "/upstream") {
            const body: Buffer[] = [];
            req.on("data", chunk => body.push(chunk));
            req.on("end", () => {
                received.push(Buffer.concat(body).toString());
                if (req.headers["x-dsh-llm-trace-local"] !== undefined) received.push("trace header leaked");
                res.writeHead(200, { "content-type": "text/plain", "x-test-private": "not observed" });
                res.end("response");
            });
            return;
        }
        void withLocalTrace(req, async () => {
            const headers = new Headers();
            for (let i = 0; i < req.rawHeaders.length; i += 2) {
                if (req.rawHeaders[i].toLowerCase() !== "host") headers.append(req.rawHeaders[i], req.rawHeaders[i + 1]);
            }
            const { response, clearTimer } = await fetchWithTimeout(`${origin}/upstream`, {
                method: "POST",
                headers,
                body: finalBody,
            });
            try {
                res.end(await response.text());
            } finally {
                clearTimer();
            }
        }).catch(error => res.destroy(error));
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    t.after(() => new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve())));
    const address = server.address();
    assert.ok(address && typeof address === "object");
    const origin = `http://127.0.0.1:${address.port}`;
    hooks[activeCall] = () => token;
    hooks[observer] = (body: string, id: string) => {
        events.push([body, id]);
        return {
            response: (response: Pick<Response, "status" | "headers">) => events.push([response.status, Array.from(response.headers)]),
            chunk: (chunk: Uint8Array) => {
                events.push(Buffer.from(chunk).toString());
                chunk.fill(0);
            },
            finish: (state: string) => events.push(state),
        };
    };
    t.after(() => { delete hooks[activeCall]; delete hooks[observer]; });
    assert.equal(localTraceHeaders("https://example.test"), undefined);
    const headers = localTraceHeaders(origin);
    assert.ok(headers);
    assert.equal(await (await fetch(origin, { headers })).text(), "response");
    delete hooks[activeCall];
    assert.equal(localTraceHeaders(origin), undefined);
    assert.equal(await (await fetch(origin)).text(), "response");
    assert.equal(await (await fetch(origin, { headers: { "x-dsh-llm-trace-local": "invalid" } })).text(), "response");
    assert.deepEqual(received, [finalBody, finalBody, finalBody]);
    assert.deepEqual(events, [[finalBody, token], [200, [["content-type", "text/plain"]]], "response", "complete"]);
});
