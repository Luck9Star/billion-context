import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import v8 from "node:v8";
import { test } from "node:test";
import { createCore, defaultConfig, defaultPrompts, type CoreMessage } from "acp-kernel";
import type { ResponsesRequestBody } from "acp-kernel/wire";
import { prepareResponses } from "../src/server/prepare-responses.ts";
import { createSession, type Session } from "../src/session.ts";
import { SessionStore, _setStoreForTest, recordToLegacyView } from "../src/persist.ts";
import { sessionResidentMaxBytes } from "../src/knobs.ts";
import { UnifiedShadow, describeViewDivergence } from "../src/storage/shadow.ts";
import { UnifiedStore } from "../src/storage/store.ts";
import { openBackend } from "../src/storage/backend.ts";
import { normalizeResponsesItemVolatileMetadata } from "../src/storage/canonical.ts";
import { ResponsesWsHistory } from "../src/responses-ws.ts";
import { openSqliteDatabase } from "../src/storage/driver.ts";
import type { LegacySessionLike } from "../src/storage/ingest.ts";
import type { ProxyOptions } from "../src/config.ts";
import { rmrf } from "./tmp-rm.ts";

const hermetic = fs.mkdtempSync(path.join(os.tmpdir(), "bili-codex-fix-hermetic-"));
process.env.XDG_STATE_HOME = path.join(hermetic, "state");
process.env.XDG_DATA_HOME = path.join(hermetic, "data");
process.env.XDG_CACHE_HOME = path.join(hermetic, "cache");
process.env.BILI_CONFIG_FILE = path.join(hermetic, "no-config.json");
process.env.BILI_PERSIST_ZSTD = "0";
process.env.BILI_STORAGE_UNIFIED = "legacy";

function makeOpts(): ProxyOptions {
    const config = defaultConfig(200_000);
    config.preserveRecentTokens = 0;
    return {
        host: "127.0.0.1",
        port: 0,
        upstream: "http://127.0.0.1:1",
        routes: {},
        modelContextLimit: 200_000,
        kernelConfig: config,
        compress: { injectTool: true, injectNudge: false },
        promptCache: { routing: "auto" },
        sessionHeader: "x-acp-session",
        log: false,
        logFile: "off",
        debug: false,
        passthrough: false,
        autoUpdate: false,
        mitm: { enabled: false, domains: [] },
    };
}

async function runPrepareCase(
    id: string,
    flushImpl: (session: Session) => Promise<{ ok: boolean; epoch: number | undefined }>,
    sessionOverride?: Session,
): Promise<{ ingestCalls: number; scheduleCalls: number }> {
    const store = new SessionStore({ enabled: false });
    let ingestCalls = 0;
    let scheduleCalls = 0;
    const anyStore = store as unknown as {
        flushSessionNow: typeof flushImpl;
        ingestRowsNow: (s: Session) => void;
        scheduleSave: (s: Session) => void;
    };
    anyStore.flushSessionNow = flushImpl;
    anyStore.ingestRowsNow = () => { ingestCalls++; };
    anyStore.scheduleSave = () => { scheduleCalls++; };
    _setStoreForTest(store);

    const opts = makeOpts();
    const core = createCore();
    const session = sessionOverride ?? createSession(id, { protocol: "responses", upstreamOrigin: "http://127.0.0.1:1" });
    if (!sessionOverride) session.meta.title = "stable title";
    session.revisionEpoch = 7;
    const socket = new net.Socket();
    const req = new http.IncomingMessage(socket);
    req.headers = { "session-id": id, "user-agent": "codex_exec/0.180.0" };
    const parsed: ResponsesRequestBody = {
        model: "gpt-5.2",
        stream: true,
        input: [{ type: "message", role: "user", content: [{ type: "input_text", text: "hello" }] }],
    };
    try {
        await prepareResponses(
            parsed,
            req,
            opts,
            core,
            opts.kernelConfig,
            defaultPrompts,
            {},
            () => {},
            session,
            { value: id, source: "header", clientProvided: true },
            false,
            "http://127.0.0.1:1",
            200_000,
            undefined,
            false,
        );
        return { ingestCalls, scheduleCalls };
    } finally {
        socket.destroy();
    }
}

test("prepareResponses: skips duplicate ingestRowsNow when snapFlush already persisted current revision", async () => {
    // Seed a steady-state session (title + metadata already settled by turn 1) so turn 2 has no post-flush mutation.
    const steady = createSession("codex-ingest-skip", { protocol: "responses", upstreamOrigin: "http://127.0.0.1:1" });
    steady.meta.title = "stable title";
    await runPrepareCase("codex-ingest-skip", async (s) => ({ ok: true, epoch: s.revisionEpoch }), steady);
    const clean = await runPrepareCase("codex-ingest-skip", async (s) => ({ ok: true, epoch: s.revisionEpoch }), steady);
    assert.equal(clean.ingestCalls, 0, "matching ok flush with unchanged state must skip second ingestRowsNow");
    assert.equal(clean.scheduleCalls, 0, "matching ok flush with unchanged state must skip redundant markDirty");

    const failed = await runPrepareCase("codex-ingest-fail", async (s) => ({ ok: false, epoch: s.revisionEpoch }));
    assert.equal(failed.ingestCalls, 1, "failed flush must still run ingestRowsNow");
    assert.equal(failed.scheduleCalls, 1, "failed flush must still markDirty");

    const advanced = await runPrepareCase("codex-ingest-advanced", async (s) => {
        const before = s.revisionEpoch;
        s.revisionEpoch = (before ?? 0) + 1;
        return { ok: true, epoch: before };
    });
    assert.equal(advanced.ingestCalls, 1, "revision bump during flush window must re-run ingestRowsNow");
    assert.equal(advanced.scheduleCalls, 1, "revision bump during flush window must markDirty");
});

test("prepareResponses: unmasked SQLite failure retries, healthy turn syncs header stats/metadata, header failure falls back", async () => {
    const prevMode = process.env.BILI_STORAGE_UNIFIED;
    const prevWriter = process.env.BILI_STORAGE_JSON_WRITER;
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_STORAGE_JSON_WRITER = "off";
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-codex-flush-retry-"));
    const store = new SessionStore({ dir, debounceMs: 60_000, enabled: true });
    _setStoreForTest(store);
    try {
        const shadow = (store as unknown as {
            shadow?: {
                sync?: {
                    ingestSession: (...args: unknown[]) => unknown;
                    updateSessionHeader: (...args: unknown[]) => boolean;
                };
            };
        }).shadow;
        assert.ok(shadow?.sync, "unified full store must expose shadow.sync");
        const origIngest = shadow.sync.ingestSession.bind(shadow.sync);
        const origUpdateHeader = shadow.sync.updateSessionHeader.bind(shadow.sync);
        let failNextIngest = false;
        let failNextHeader = false;
        let ingestCalls = 0;
        let headerCalls = 0;
        shadow.sync.ingestSession = (...args: unknown[]) => {
            ingestCalls++;
            if (failNextIngest) {
                failNextIngest = false;
                throw new Error("simulated sqlite write failure");
            }
            return origIngest(...args);
        };
        shadow.sync.updateSessionHeader = (...args: unknown[]) => {
            headerCalls++;
            if (failNextHeader) {
                failNextHeader = false;
                throw new Error("simulated sqlite header update failure");
            }
            return origUpdateHeader(...args);
        };
        const origIngestRowsNow = store.ingestRowsNow.bind(store);
        let ingestRowsCalls = 0;
        (store as unknown as { ingestRowsNow: typeof origIngestRowsNow }).ingestRowsNow = (s: Session) => {
            ingestRowsCalls++;
            return origIngestRowsNow(s);
        };

        const opts = makeOpts();
        const core = createCore();
        const id = "codex-real-flush-retry";
        const session = createSession(id, { protocol: "responses", upstreamOrigin: "http://127.0.0.1:1" });
        const socket = new net.Socket();
        const runTurn = async (text: string) => {
            const req = new http.IncomingMessage(socket);
            req.headers = { "session-id": id, "user-agent": "codex_exec/0.180.0" };
            await prepareResponses(
                { model: "gpt-5.2", stream: true, input: [{ type: "message", role: "user", content: [{ type: "input_text", text }] }] },
                req, opts, core, opts.kernelConfig, defaultPrompts, {}, () => {},
                session, { value: id, source: "header", clientProvided: true },
                false, "http://127.0.0.1:1", 200_000, undefined, false,
            );
        };
        const readDb = () => {
            const db = UnifiedStore.open(path.join(dir, "index.db"));
            try {
                const row = db.getSessionRow(id);
                assert.ok(row, "session row must exist in SQLite");
                return {
                    refs: db.getRefs(id).length,
                    meta: JSON.parse(row.metaJson) as Record<string, unknown>,
                    stats: JSON.parse(row.statsJson) as Record<string, unknown>,
                    metadata: JSON.parse(row.metadataJson) as Record<string, unknown>,
                };
            } finally {
                db.close();
            }
        };
        try {
            // Turn 1: auto-derived title must be persisted to SQLite (restored parent assertion).
            await runTurn("first prompt title seed");
            const afterTurn1 = readDb();
            assert.ok(afterTurn1.refs >= 1);
            assert.equal(afterTurn1.meta.title, "first prompt title seed", "turn 1 auto-derived title must be persisted to SQLite");

            // Turn 2: steady-state title is now settled; ONLY the SQLite first-write failure triggers retry.
            ingestRowsCalls = 0;
            ingestCalls = 0;
            failNextIngest = true;
            await runTurn("turn two triggers sqlite failure");
            assert.equal(ingestRowsCalls, 1, "SQLite failure in snapFlush must trigger ingestRowsNow retry without title change");
            assert.ok(ingestCalls >= 2, `underlying ingestSession must have been retried, got ${ingestCalls}`);
            const afterTurn2 = readDb();
            assert.ok(afterTurn2.refs > afterTurn1.refs, `retry must persist new turn-2 ref (${afterTurn2.refs} vs ${afterTurn1.refs})`);

            // Turn 3: healthy SQLite with much larger prompt updates contextTokens/localInputEstimate/systemPromptTokens
            // while skipping duplicate full ingestRowsNow via lightweight header sync.
            ingestRowsCalls = 0;
            headerCalls = 0;
            session.stats.contextTokens = 5;
            await runTurn("L".repeat(8000));
            assert.equal(ingestRowsCalls, 0, "healthy steady-state turn must skip duplicate full ingestRowsNow");
            assert.equal(headerCalls, 1, "post-flush stats/metadata change must run updateSessionHeader");
            const afterTurn3 = readDb();
            assert.ok(session.stats.contextTokens > 1000, `expected contextTokens > 1000, got ${session.stats.contextTokens}`);
            assert.equal(afterTurn3.stats.contextTokens, session.stats.contextTokens, "SQLite statsJson.contextTokens must match updated live value");
            assert.equal(afterTurn3.stats.localInputEstimate, session.stats.localInputEstimate, "SQLite statsJson.localInputEstimate must match updated live value");
            assert.equal(afterTurn3.metadata.systemPromptTokens, session.metadata.systemPromptTokens, "SQLite metadataJson.systemPromptTokens must match updated live value");

            // Turn 4: updateSessionHeader failure fails closed back to full ingestRowsNow and still persists stats.
            ingestRowsCalls = 0;
            headerCalls = 0;
            failNextHeader = true;
            await runTurn("M".repeat(12000));
            assert.equal(headerCalls, 1, "turn 4 must attempt updateSessionHeader");
            assert.equal(ingestRowsCalls, 1, "failed updateSessionHeader must fall back to full ingestRowsNow");
            const afterTurn4 = readDb();
            assert.equal(afterTurn4.stats.contextTokens, session.stats.contextTokens, "fallback full ingest must persist updated contextTokens");
        } finally {
            socket.destroy();
        }
    } finally {
        store.cancelAll();
        store.closeQuietly();
        process.env.BILI_STORAGE_UNIFIED = prevMode;
        process.env.BILI_STORAGE_JSON_WRITER = prevWriter;
        rmrf(dir);
    }
});

test("prepareResponses: dual-write header sync keeps monotonic updated_at so reload preserves new systemPromptTokens", async () => {
    const prevMode = process.env.BILI_STORAGE_UNIFIED;
    const prevWriter = process.env.BILI_STORAGE_JSON_WRITER;
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_STORAGE_JSON_WRITER = "on";
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-codex-dualwrite-ts-"));
    const store = new SessionStore({ dir, debounceMs: 60_000, enabled: true });
    _setStoreForTest(store);
    const socket = new net.Socket();
    try {
        const shadow = (store as unknown as { shadow?: { sync?: { updateSessionHeader: (...args: unknown[]) => boolean } } }).shadow;
        assert.ok(shadow?.sync);
        const origHeader = shadow.sync.updateSessionHeader.bind(shadow.sync);
        let headerCalls = 0;
        shadow.sync.updateSessionHeader = (...args: unknown[]) => { headerCalls++; return origHeader(...args); };
        const origIngestRows = store.ingestRowsNow.bind(store);
        let ingestRowsCalls = 0;
        (store as unknown as { ingestRowsNow: typeof origIngestRows }).ingestRowsNow = (s: Session) => { ingestRowsCalls++; return origIngestRows(s); };

        const opts = makeOpts();
        const core = createCore();
        const id = "codex-dualwrite-monotonic";
        const session = createSession(id, { protocol: "responses", upstreamOrigin: "http://127.0.0.1:1" });
        session.meta.title = "stable title";
        const runTurn = async (text: string, tools?: ResponsesRequestBody["tools"]) => {
            const req = new http.IncomingMessage(socket);
            req.headers = { "session-id": id, "user-agent": "codex_exec/0.180.0" };
            await prepareResponses(
                { model: "gpt-5.2", stream: true, input: [{ type: "message", role: "user", content: [{ type: "input_text", text }] }], ...(tools ? { tools } : {}) },
                req, opts, core, opts.kernelConfig, defaultPrompts, {}, () => {},
                session, { value: id, source: "header", clientProvided: true },
                false, "http://127.0.0.1:1", 200_000, undefined, false,
            );
        };

        // Turn 1: seed dual-write envelope + SQLite row with small systemPromptTokens.
        await runTurn("seed small prompt");
        const initialSysTokens = session.metadata.systemPromptTokens as number;
        await new Promise((r) => setTimeout(r, 15));

        // Turn 2: simulate lagged session.lastSeen (older than envelope savedAt) and inflate tools so systemPromptTokens jumps.
        const beforeTurn2 = Date.now();
        session.lastSeen = beforeTurn2 - 500;
        ingestRowsCalls = 0;
        headerCalls = 0;
        await runTurn("small user text", [
            { type: "function", name: "big_tool", description: "T".repeat(16_000), parameters: { type: "object", properties: {} } },
        ]);
        const updatedSysTokens = session.metadata.systemPromptTokens as number;
        assert.ok(updatedSysTokens > initialSysTokens + 1000, `expected systemPromptTokens jump (${updatedSysTokens} vs ${initialSysTokens})`);
        assert.equal(headerCalls, 1, "turn 2 must take updateSessionHeader fast path");
        assert.equal(ingestRowsCalls, 0, "turn 2 must skip full ingestRowsNow");

        // Direct SQL MAX guard check: a lagged updateSessionHeader call must never roll back updated_at.
        const db = UnifiedStore.open(path.join(dir, "index.db"));
        try {
            const row = db.getSessionRow(id);
            assert.ok(row);
            assert.ok(row.updatedAt >= beforeTurn2, `header sync updated_at (${row.updatedAt}) must be >= turn-2 envelope time (${beforeTurn2})`);
            const kept = db.updateSessionHeader({
                sessionId: id,
                parentSessionId: row.parentSessionId ?? null,
                protocol: row.protocol ?? null,
                label: row.label ?? null,
                title: row.title ?? null,
                hostTitle: row.hostTitle ?? null,
                namespace: row.namespace ?? "proxy",
                origin: row.origin ?? null,
                updatedAt: row.updatedAt - 500,
                metaJson: row.metaJson,
                statsJson: row.statsJson,
                metadataJson: row.metadataJson,
            });
            assert.equal(kept, true);
            assert.equal(db.getSessionRow(id)?.updatedAt, row.updatedAt, "SQL MAX(updated_at, @updatedAt) must prevent timestamp rollback");
        } finally {
            db.close();
        }

        // Reload via loadAll() (exercises buildForLoadAll stale-envelope guard) and verify new systemPromptTokens survived.
        const freshStore = new SessionStore({ dir, debounceMs: 60_000, enabled: true });
        try {
            const loaded = await freshStore.loadAll();
            const reloaded = loaded.get(id);
            assert.ok(reloaded, "loadAll must return dual-write session");
            assert.equal(reloaded.metadata.systemPromptTokens, updatedSysTokens, "reload must keep updated systemPromptTokens instead of stale JSON envelope");
            assert.equal(reloaded.stats.contextTokens, session.stats.contextTokens, "reload must keep updated contextTokens");
        } finally {
            freshStore.cancelAll();
            freshStore.closeQuietly();
        }
    } finally {
        socket.destroy();
        store.cancelAll();
        store.closeQuietly();
        process.env.BILI_STORAGE_UNIFIED = prevMode;
        process.env.BILI_STORAGE_JSON_WRITER = prevWriter;
        rmrf(dir);
    }
});

test("prepareResponses: async StorageBackend first-write failure on steady turn retries to persist refs", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-codex-async-retry-"));
    const realBackend = await openBackend("sqlite", path.join(dir, "index.db"));
    let attempts = 0;
    let failNext = false;
    const wrappedBackend = new Proxy(realBackend, {
        get(target, prop, receiver) {
            if (prop === "ingestSession") {
                return async (...args: Parameters<typeof target.ingestSession>) => {
                    attempts++;
                    if (failNext) {
                        failNext = false;
                        throw new Error("simulated async sqlite write failure");
                    }
                    return target.ingestSession(...args);
                };
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
        },
    });
    const shadow = UnifiedShadow.fromBackend("full", wrappedBackend, recordToLegacyView);
    const store = new SessionStore({ dir, debounceMs: 60_000, enabled: true, shadow });
    _setStoreForTest(store);
    const socket = new net.Socket();
    try {
        const opts = makeOpts();
        const core = createCore();
        const id = "codex-async-retry";
        const session = createSession(id, { protocol: "responses", upstreamOrigin: "http://127.0.0.1:1" });
        session.meta.title = "stable title";
        const runTurn = async (text: string) => {
            const req = new http.IncomingMessage(socket);
            req.headers = { "session-id": id, "user-agent": "codex_exec/0.180.0" };
            await prepareResponses(
                { model: "gpt-5.2", stream: true, input: [{ type: "message", role: "user", content: [{ type: "input_text", text }] }] },
                req, opts, core, opts.kernelConfig, defaultPrompts, {}, () => {},
                session, { value: id, source: "header", clientProvided: true },
                false, "http://127.0.0.1:1", 200_000, undefined, false,
            );
        };

        // Turn 1: warm up title + initial localInputEstimate/systemPromptTokens.
        await runTurn("async steady probe AAAA");
        const settleDeadline1 = Date.now() + 5000;
        let refsAfterTurn1 = 0;
        while (Date.now() < settleDeadline1) {
            refsAfterTurn1 = (await realBackend.getRefs(id)).length;
            if (refsAfterTurn1 >= 1 && attempts >= 2) break;
            await new Promise((r) => setTimeout(r, 15));
        }
        assert.ok(refsAfterTurn1 >= 1);

        // Turn 2 (healthy): stabilize stats (e.g. contextTokens 0 -> 23) so Turn 3 is true steady state.
        const beforeTurn2 = attempts;
        await runTurn("async steady probe BBBB");
        const settleDeadline2 = Date.now() + 5000;
        let refsAfterTurn2 = 0;
        while (Date.now() < settleDeadline2) {
            refsAfterTurn2 = (await realBackend.getRefs(id)).length;
            if (attempts - beforeTurn2 >= 2 && refsAfterTurn2 > refsAfterTurn1) break;
            await new Promise((r) => setTimeout(r, 15));
        }
        assert.ok(refsAfterTurn2 > refsAfterTurn1);
        assert.ok(session.stats.contextTokens > 0, `expected stabilized contextTokens > 0, got ${session.stats.contextTokens}`);
        const statsBeforeTurn3 = JSON.stringify({ ...session.stats, requests: 0 });
        const metaBeforeTurn3 = JSON.stringify(session.metadata);

        // Turn 3: true steady-state (stats excl. pre-flush requests + metadata + title unchanged) with 1-shot async write failure.
        // Reverting prepare-responses.ts syncDurable check to parent logic skips ingestRowsNow and fails here.
        const beforeTurn3 = attempts;
        failNext = true;
        await runTurn("async steady probe CCCC");
        assert.equal(JSON.stringify({ ...session.stats, requests: 0 }), statsBeforeTurn3, "turn 3 must be true steady state (stats unchanged)");
        assert.equal(JSON.stringify(session.metadata), metaBeforeTurn3, "turn 3 must be true steady state (metadata unchanged)");
        const deadline = Date.now() + 1500;
        let refsAfterTurn3 = 0;
        while (Date.now() < deadline) {
            refsAfterTurn3 = (await realBackend.getRefs(id)).length;
            if (attempts - beforeTurn3 >= 2 && refsAfterTurn3 > refsAfterTurn2) break;
            await new Promise((r) => setTimeout(r, 15));
        }
        assert.ok(attempts - beforeTurn3 >= 2, `steady-state async write failure must retry, got turn3 attempts=${attempts - beforeTurn3}`);
        assert.ok(refsAfterTurn3 > refsAfterTurn2, `retried async write must persist new turn-3 ref (${refsAfterTurn3} vs ${refsAfterTurn2})`);
    } finally {
        socket.destroy();
        store.cancelAll();
        await store.closeQuietlyAsync();
        rmrf(dir);
    }
});

test("prepareResponses: healthy async StorageBackend writes 7 times across 3 turns (no extra scheduled saves)", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-codex-async-healthy-"));
    const realBackend = await openBackend("sqlite", path.join(dir, "index.db"));
    let attempts = 0;
    const wrappedBackend = new Proxy(realBackend, {
        get(target, prop, receiver) {
            if (prop === "ingestSession") {
                return async (...args: Parameters<typeof target.ingestSession>) => {
                    attempts++;
                    return target.ingestSession(...args);
                };
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
        },
    });
    const shadow = UnifiedShadow.fromBackend("full", wrappedBackend, recordToLegacyView);
    const store = new SessionStore({ dir, debounceMs: 10, enabled: true, shadow });
    _setStoreForTest(store);
    const socket = new net.Socket();
    try {
        const opts = makeOpts();
        const core = createCore();
        const id = "codex-async-healthy-7";
        const session = createSession(id, { protocol: "responses", upstreamOrigin: "http://127.0.0.1:1" });
        const runTurn = async (text: string) => {
            const req = new http.IncomingMessage(socket);
            req.headers = { "session-id": id, "user-agent": "codex_exec/0.180.0" };
            await prepareResponses(
                { model: "gpt-5.2", stream: true, input: [{ type: "message", role: "user", content: [{ type: "input_text", text }] }] },
                req, opts, core, opts.kernelConfig, defaultPrompts, {}, () => {},
                session, { value: id, source: "header", clientProvided: true },
                false, "http://127.0.0.1:1", 200_000, undefined, false,
            );
            await new Promise((r) => setTimeout(r, 80));
        };

        await runTurn("first async title");
        await runTurn("second async turn");
        await runTurn("third async turn");
        assert.equal(attempts, 7, `healthy 3-turn async path must match baseline 7 writes, got ${attempts}`);
        const row = await realBackend.getSessionRow(id);
        assert.ok(row && JSON.parse(row.metaJson).title === "first async title");
        assert.ok((await realBackend.getRefs(id)).length >= 3);
    } finally {
        socket.destroy();
        store.cancelAll();
        await store.closeQuietlyAsync();
        rmrf(dir);
    }
});

test("canonical & WS continuation: preserves own __proto__ keys instead of swallowing them", () => {
    const itemA = JSON.parse(
        '{"type":"message","id":"msg_p1","role":"assistant","status":"completed","__proto__":{"top":"v1"},"metadata":{"turn_id":"t1","__proto__":{"m":"a"}},"internal_chat_message_metadata_passthrough":{"turn_id":"t1","create_time":1798291180.5,"__proto__":{"p":"x"}},"content":[{"type":"output_text","text":"hi"}]}',
    ) as Record<string, unknown>;
    const normalizedA = normalizeResponsesItemVolatileMetadata(itemA) as Record<string, unknown>;
    assert.ok(Object.hasOwn(normalizedA, "__proto__"), "top-level own __proto__ must be preserved");
    assert.deepEqual(Object.getOwnPropertyDescriptor(normalizedA, "__proto__")?.value, { top: "v1" });
    const normMeta = normalizedA.metadata as Record<string, unknown>;
    assert.ok(Object.hasOwn(normMeta, "__proto__"), "metadata own __proto__ must survive when turn_id is stripped");
    assert.deepEqual(Object.getOwnPropertyDescriptor(normMeta, "__proto__")?.value, { m: "a" });
    const normPass = normalizedA.internal_chat_message_metadata_passthrough as Record<string, unknown>;
    assert.ok(Object.hasOwn(normPass, "__proto__"), "passthrough own __proto__ must survive volatile stripping");
    assert.deepEqual(Object.getOwnPropertyDescriptor(normPass, "__proto__")?.value, { p: "x" });

    // WS continuation: same __proto__ with changed turn_id -> delta; changed or removed __proto__ -> full.
    const history = new ResponsesWsHistory();
    const seedReq = { model: "gpt-5.2", input: [{ type: "message", role: "user", content: "q" }] };
    history.commit(seedReq, { id: "resp_proto_1", status: "completed", output: [itemA] });
    const sameProtoEcho = JSON.parse(
        '{"type":"message","id":"msg_p1","role":"assistant","status":"completed","__proto__":{"top":"v1"},"metadata":{"turn_id":"t2","__proto__":{"m":"a"}},"internal_chat_message_metadata_passthrough":{"turn_id":"t2","create_time":1798299999.1,"__proto__":{"p":"x"}},"content":[{"type":"output_text","text":"hi"}]}',
    ) as Record<string, unknown>;
    const deltaReq = history.continuation({
        model: "gpt-5.2",
        input: [...seedReq.input, sameProtoEcho, { type: "message", role: "user", content: "next" }],
    });
    assert.equal(deltaReq.previous_response_id, "resp_proto_1", "matching own __proto__ with volatile churn must stay delta");

    const changedProtoEcho = JSON.parse(
        '{"type":"message","id":"msg_p1","role":"assistant","status":"completed","__proto__":{"top":"v1"},"metadata":{"turn_id":"t2","__proto__":{"m":"a"}},"internal_chat_message_metadata_passthrough":{"turn_id":"t2","create_time":1798299999.1,"__proto__":{"p":"changed"}},"content":[{"type":"output_text","text":"hi"}]}',
    ) as Record<string, unknown>;
    const fullChanged = history.continuation({
        model: "gpt-5.2",
        input: [...seedReq.input, changedProtoEcho, { type: "message", role: "user", content: "next" }],
    });
    assert.equal(fullChanged.previous_response_id, undefined, "changed own __proto__ must fall back to full");

    const removedProtoEcho = JSON.parse(
        '{"type":"message","id":"msg_p1","role":"assistant","status":"completed","__proto__":{"top":"v1"},"metadata":{"turn_id":"t2","__proto__":{"m":"a"}},"internal_chat_message_metadata_passthrough":{"turn_id":"t2","create_time":1798299999.1},"content":[{"type":"output_text","text":"hi"}]}',
    ) as Record<string, unknown>;
    const fullRemoved = history.continuation({
        model: "gpt-5.2",
        input: [...seedReq.input, removedProtoEcho, { type: "message", role: "user", content: "next" }],
    });
    assert.equal(fullRemoved.previous_response_id, undefined, "removed own __proto__ must fall back to full");

    // Shadow digest divergence must also detect changed own __proto__ in passthrough and metadata.
    const msgA = mkCodexMsg(1, itemA);
    const msgChangedPass = mkCodexMsg(1, changedProtoEcho);
    assert.deepEqual(
        describeViewDivergence({ lastMessages: [msgA] }, { lastMessages: [msgChangedPass] }).keys,
        ["lastMessages"],
        "shadow divergence must detect changed own __proto__ inside passthrough",
    );
    const changedMetaEcho = JSON.parse(
        '{"type":"message","id":"msg_p1","role":"assistant","status":"completed","__proto__":{"top":"v1"},"metadata":{"turn_id":"t2","__proto__":{"m":"b"}},"internal_chat_message_metadata_passthrough":{"turn_id":"t2","create_time":1798299999.1,"__proto__":{"p":"x"}},"content":[{"type":"output_text","text":"hi"}]}',
    ) as Record<string, unknown>;
    assert.deepEqual(
        describeViewDivergence({ lastMessages: [msgA] }, { lastMessages: [mkCodexMsg(1, changedMetaEcho)] }).keys,
        ["lastMessages"],
        "shadow divergence must detect changed own __proto__ inside metadata",
    );
});

function mkCodexMsg(i: number, rawOverride?: Record<string, unknown>): CoreMessage {
    return {
        id: `h_codex_${i}`,
        role: i % 2 === 0 ? "user" : "assistant",
        contentType: "text",
        text: `codex message ${i}`,
        ...(i === 1
            ? {
                rawResponsesItem: rawOverride ?? {
                    type: "message",
                    id: "msg_codex_1",
                    role: "assistant",
                    status: "completed",
                    metadata: { turn_id: "01a2b281-b857-7b61-b805-4d0f4cccaccb" },
                    internal_chat_message_metadata_passthrough: {
                        content_token_count: 55,
                        create_time: 1798291180.2253606,
                        turn_id: "01a2b281-b857-7b61-b805-4d0f4cccaccb",
                    },
                    content: [{ type: "output_text", text: "codex message 1", annotations: [], logprobs: [] }],
                    phase: "commentary",
                },
            }
            : {}),
    } as CoreMessage;
}

function mkLegacy(id: string, lastMessages: LegacySessionLike["lastMessages"], metadata: Record<string, unknown> = {}): LegacySessionLike {
    return {
        id,
        createdAt: 1_000,
        lastSeen: 2_000,
        meta: { protocol: "responses" },
        stats: { requests: 1 },
        metadata,
        state: { blocks: [], messageRefs: { byRaw: {}, byRef: {} }, nextBlockId: 1, nextRunId: 1 },
        blockContents: new Map(),
        lastMessages,
        lastMessagesFolded: false,
    };
}

interface ShadowStats {
    deltaIngests: number;
    verifyOk: number;
    verifyDrift: number;
}

test("shadowDigest: normalizes only volatile rawResponsesItem bookkeeping and recovers late tool_result_metadata drift", () => {
    const m1 = mkCodexMsg(1, {
        type: "message",
        id: "msg_codex_1",
        role: "assistant",
        status: "completed",
        metadata: { turn_id: "01a2b281-b857-7b61-b805-4d0f4cccaccb" },
        internal_chat_message_metadata_passthrough: {
            content_token_count: 55,
            create_time: 1798291180.2253606,
            turn_id: "01a2b281-b857-7b61-b805-4d0f4cccaccb",
            executed_tool_calls: [{ call_id: "call_1", tool_result_metadata: { status: "ok", extra: "v1" } }],
        },
        content: [{ type: "output_text", text: "codex message 1", annotations: [], logprobs: [] }],
        phase: "commentary",
    });
    const m1Echoed = mkCodexMsg(1, {
        type: "message",
        id: "msg_codex_1",
        role: "assistant",
        status: "completed",
        internal_chat_message_metadata_passthrough: {
            turn_id: "01a2b281-9999-7b61-b805-4d0f4cccaccb",
            create_time: 1798291999.5,
            content_item_kinds: ["unknown"],
            executed_tool_calls: [{ call_id: "call_1", tool_result_metadata: { status: "ok", extra: "v1" } }],
        },
        content: [{ type: "output_text", text: "codex message 1", annotations: [], logprobs: [] }],
        phase: "commentary",
    });

    assert.deepEqual(
        describeViewDivergence({ lastMessages: [m1] }, { lastMessages: [m1Echoed] }).keys,
        [],
        "volatile bookkeeping keys must not report divergence when executed_tool_calls match",
    );
    assert.deepEqual(
        describeViewDivergence({ metadata: { a: 1 }, lastMessages: [m1] }, { metadata: { a: 2 }, lastMessages: [m1Echoed] }).keys,
        ["metadata"],
        "top-level session metadata must remain digested",
    );
    const customMetaDiff = describeViewDivergence(
        { lastMessages: [mkCodexMsg(1, { ...(m1Echoed as unknown as { rawResponsesItem: Record<string, unknown> }).rawResponsesItem, metadata: { turn_id: "t1", custom: "a" } })] },
        { lastMessages: [mkCodexMsg(1, { ...(m1Echoed as unknown as { rawResponsesItem: Record<string, unknown> }).rawResponsesItem, metadata: { turn_id: "t2", custom: "b" } })] },
    );
    assert.deepEqual(customMetaDiff.keys, ["lastMessages"], "non-turn_id metadata keys must remain digested");
    const semanticDiff = describeViewDivergence(
        { lastMessages: [m1] },
        { lastMessages: [mkCodexMsg(1, { ...(m1Echoed as unknown as { rawResponsesItem: Record<string, unknown> }).rawResponsesItem, status: "incomplete" })] },
    );
    assert.deepEqual(semanticDiff.keys, ["lastMessages"]);
    assert.deepEqual(semanticDiff.tailSlot?.nestedFields, { rawResponsesItem: ["status"] });

    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-codex-shadow-"));
    try {
        const shadow = UnifiedShadow.maybeOpen(dir, { BILI_STORAGE_UNIFIED: "shadow" }, (r) => r as LegacySessionLike);
        assert.ok(shadow);
        try {
            const sid = "codex-shadow-norm";
            const mkList = (len: number, slot1: CoreMessage) => Array.from({ length: len }, (_, i) => i === 1 ? slot1 : mkCodexMsg(i));
            let k = 5;
            shadow.record(mkLegacy(sid, mkList(k, m1)));
            const stats = (shadow as unknown as { stats: ShadowStats }).stats;
            assert.equal(stats.verifyOk, 1);

            // Benign echo churn: metadata.turn_id dropped + passthrough bookkeeping rewritten, executed_tool_calls identical.
            const db = openSqliteDatabase(path.join(dir, "index.db")).db;
            const row = db.prepare("SELECT content_hash FROM messages WHERE session_id = ? AND msg_id = 'h_codex_1'").get(sid) as { content_hash: string };
            assert.ok(row);
            db.prepare("UPDATE content SET bytes = ? WHERE hash = ?")
                .run(Buffer.from(JSON.stringify(m1Echoed), "utf8"), row.content_hash);
            db.close();

            for (let i = 0; i < 20; i++) {
                k += 1;
                shadow.record(mkLegacy(sid, mkList(k, m1)));
            }
            assert.equal(stats.verifyDrift, 0, "volatile rawResponsesItem bookkeeping churn must not trigger DIGEST DRIFT");
            assert.ok(stats.deltaIngests > 0, "watermark stays intact so delta fast path keeps running");

            // Late tool result: live view gains executed_tool_calls[0].tool_result_metadata absent in stored SQLite row.
            const m1LateTool = mkCodexMsg(1, {
                ...(m1Echoed as unknown as { rawResponsesItem: Record<string, unknown> }).rawResponsesItem,
                internal_chat_message_metadata_passthrough: {
                    turn_id: "01a2b281-9999-7b61-b805-4d0f4cccaccb",
                    create_time: 1798291999.5,
                    executed_tool_calls: [{ call_id: "call_1", tool_result_metadata: { status: "ok", extra: "late-result" } }],
                },
            });
            for (let i = 0; i < 20; i++) {
                k += 1;
                shadow.record(mkLegacy(sid, mkList(k, m1LateTool)));
            }
            assert.equal(stats.verifyDrift, 1, "late tool_result_metadata divergence MUST trigger DIGEST DRIFT");
            // Next save after watermark drop must re-ingest and recover the late tool_result_metadata in SQLite.
            k += 1;
            shadow.record(mkLegacy(sid, mkList(k, m1LateTool)));
            const dbCheck = openSqliteDatabase(path.join(dir, "index.db")).db;
            const recovered = dbCheck.prepare("SELECT CAST(c.bytes AS TEXT) AS text FROM messages m JOIN content c ON m.content_hash = c.hash WHERE m.session_id = ? AND m.msg_id = 'h_codex_1' ORDER BY m.seq DESC LIMIT 1").get(sid) as { text: string };
            dbCheck.close();
            assert.ok(recovered.text.includes("late-result"), "SQLite must recover the late tool_result_metadata after drift");
        } finally {
            shadow.close();
        }
    } finally {
        rmrf(dir);
    }
});

test("sessionResidentMaxBytes: defaults to min(4GiB, 0.5 * heap_size_limit) and honors env override", () => {
    const saved = process.env.BILI_SESSION_RESIDENT_MAX_BYTES;
    const savedCfg = process.env.BILI_CONFIG_FILE;
    delete process.env.BILI_SESSION_RESIDENT_MAX_BYTES;
    process.env.BILI_CONFIG_FILE = path.join(hermetic, "no-config.json");
    try {
        const heapLimit = v8.getHeapStatistics().heap_size_limit;
        const cap = sessionResidentMaxBytes();
        const expected = Math.min(4 * 1024 * 1024 * 1024, Math.floor(0.5 * heapLimit));
        assert.equal(cap, expected);
        assert.ok(cap <= Math.floor(0.5 * heapLimit));
        assert.ok(cap <= 4 * 1024 * 1024 * 1024);

        process.env.BILI_SESSION_RESIDENT_MAX_BYTES = "123456";
        assert.equal(sessionResidentMaxBytes(), 123456);
    } finally {
        if (saved === undefined) delete process.env.BILI_SESSION_RESIDENT_MAX_BYTES;
        else process.env.BILI_SESSION_RESIDENT_MAX_BYTES = saved;
        if (savedCfg === undefined) delete process.env.BILI_CONFIG_FILE;
        else process.env.BILI_CONFIG_FILE = savedCfg;
    }
});
