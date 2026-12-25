// #8486: inside a Codex Responses-WebSocket turn the request dispatch runs
// inside withFetchTransport(WS transport), and every nested fetch inherits it.
// The external-summary HTTP candidate must NOT: the WS guard rejects any
// non-/responses POST ("Unsupported request in Responses WebSocket transport"),
// so a Chat-Completions summary died in ~5ms before HTTP dispatch, tripped the
// compress circuit breaker, and the receipt hid the reason behind `t0:error`.
import assert from "node:assert/strict";
import http from "node:http";
import { afterEach, test } from "node:test";
import { ExternalSummaryExecutor, type SummaryWork } from "../src/external-summary.js";
import { createSummaryHttpCandidate, type SummaryHttpTarget } from "../src/external-summary-http.js";
import { withFetchTransport } from "../src/fetch-transport.js";
import { fetchWithTimeout, _liveUpstreamTimersForTest, type FetchOptions } from "../src/fetch-util.js";
import { describeExternalSummaryFailure } from "../src/external-summary.js";

process.env.NODE_ENV = "test";

const work: SummaryWork = { content: "Prior evidence and decisions", reference: "Read-only current task", instructions: "Preserve unfinished objectives" };
const budget = { totalTimeoutMs: 4000, targetTimeoutMs: 1500, maxSummaryBytes: 2048 };
const summary = "Retained decisions, evidence, constraints and unfinished objectives.";
const GUARD = "Unsupported request in Responses WebSocket transport";

/** Mirrors ResponsesWsUpstream.fetch's admission guard (src/responses-ws.ts). */
function wsGuard(calls: { inherited: number }): (url: string, options: FetchOptions) => Promise<Response> {
    return async (url, options) => {
        calls.inherited += 1;
        const body = options.body === undefined ? undefined : String(options.body);
        if (options.method !== "POST" || !new URL(url).pathname.endsWith("/responses") || body === undefined) throw new Error(GUARD);
        return new Response("{}");
    };
}

async function upstream(handler: (req: http.IncomingMessage, res: http.ServerResponse) => void, run: (url: string) => Promise<void>): Promise<void> {
    const server = http.createServer((req, res) => { void Promise.resolve().then(() => handler(req, res)).catch(() => { res.writeHead(500); res.end(); }); });
    await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
    const address = server.address();
    assert.ok(address && typeof address !== "string");
    try { await run(`http://127.0.0.1:${address.port}`); }
    finally { await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); }); }
}

afterEach(() => assert.equal(_liveUpstreamTimersForTest(), 0));

test("#8486 negative control: a bare fetchWithTimeout inherits the WS transport and hits its guard; forceDirect bypasses it", async () => {
    const calls = { inherited: 0 };
    await upstream((_req, res) => { res.setHeader("content-type", "application/json"); res.end("{}"); }, async (url) => {
        await withFetchTransport(wsGuard(calls), async () => {
            await assert.rejects(
                fetchWithTimeout(`${url}/v1/chat/completions`, { method: "POST", body: "{}" }, 2000),
                { message: GUARD },
            );
            const direct = await fetchWithTimeout(`${url}/v1/chat/completions`, { method: "POST", body: "{}" }, 2000, undefined, true);
            direct.clearTimer();
            assert.equal(await direct.response.text(), "{}");
        });
    });
    assert.equal(calls.inherited, 1, "only the control call reached the WS transport");
});

test("#8486: a Chat-Completions summary candidate succeeds from inside an active Responses-WS transport", async () => {
    const calls = { inherited: 0 };
    let auth: string | string[] | undefined;
    await upstream((req, res) => {
        auth = req.headers.authorization;
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ choices: [{ message: { content: summary }, finish_reason: "stop" }] }));
    }, async (url) => {
        const target: SummaryHttpTarget = { url: `${url}/v1/chat/completions`, protocol: "openai", model: "external-summary-model", headers: { authorization: "Bearer summary-key" }, stream: false };
        const result = await withFetchTransport(wsGuard(calls), () =>
            new ExternalSummaryExecutor(1).execute(work, [createSummaryHttpCandidate(target, 4096)], budget));
        assert.equal(result.status, "success", `attempts=${JSON.stringify(result.attempts)}`);
        if (result.status === "success") assert.equal(result.summary, summary);
    });
    assert.equal(calls.inherited, 0, "the summary never entered the WS transport");
    assert.equal(auth, "Bearer summary-key", "the candidate's own credential rides the direct request");
});

test("#8486: a Responses-protocol summary candidate also bypasses the WS transport (URL ends in /responses but is not the WS peer)", async () => {
    const calls = { inherited: 0 };
    await upstream((_req, res) => {
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ status: "completed", output_text: summary }));
    }, async (url) => {
        const target: SummaryHttpTarget = { url: `${url}/v1/responses`, protocol: "responses", model: "external-summary-model", headers: {}, stream: false };
        const result = await withFetchTransport(wsGuard(calls), () =>
            new ExternalSummaryExecutor(1).execute(work, [createSummaryHttpCandidate(target, 4096)], budget));
        assert.equal(result.status, "success", `attempts=${JSON.stringify(result.attempts)}`);
    });
    assert.equal(calls.inherited, 0, "even a /responses summary goes direct, not to the WS peer");
});

test("#8486: when the guard error does surface, the receipt names it instead of an opaque t0:error", async () => {
    const result = await new ExternalSummaryExecutor(1).execute(work, [{ summarize: async () => { throw new Error(GUARD); } }], budget);
    assert.equal(result.status, "failed");
    if (result.status === "failed") assert.equal(result.reason, "exhausted");
    assert.deepEqual(result.attempts, [{ targetIndex: 0, outcome: "error", detail: GUARD }]);
    const batch = await new ExternalSummaryExecutor(1).executeBatch([work], [{ summarize: async () => { throw new Error(GUARD); } }], budget);
    assert.match(describeExternalSummaryFailure(batch), /t0:error \(Unsupported request in Responses WebSocket transport\)/);
});
