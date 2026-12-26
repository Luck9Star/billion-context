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
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { sessionResidentMaxBytes } from "../src/knobs.ts";
import { UnifiedShadow, describeViewDivergence } from "../src/storage/shadow.ts";
import { UnifiedStore } from "../src/storage/store.ts";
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

test("prepareResponses: SQLite first-write failure keeps retry, turn 1 persists title, turn 2 dedups", async () => {
    const prevMode = process.env.BILI_STORAGE_UNIFIED;
    const prevWriter = process.env.BILI_STORAGE_JSON_WRITER;
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_STORAGE_JSON_WRITER = "off";
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-codex-flush-retry-"));
    const store = new SessionStore({ dir, debounceMs: 60_000, enabled: true });
    _setStoreForTest(store);
    try {
        const shadow = (store as unknown as { shadow?: { sync?: { ingestSession: (...args: unknown[]) => unknown } } }).shadow;
        assert.ok(shadow?.sync, "unified full store must expose shadow.sync");
        const origIngest = shadow.sync.ingestSession.bind(shadow.sync);
        let calls = 0;
        shadow.sync.ingestSession = (...args: unknown[]) => {
            calls++;
            if (calls === 1) throw new Error("simulated sqlite write failure");
            return origIngest(...args);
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
        try {
            // Turn 1: snapFlush's SQLite write fails once; ingestRowsNow MUST retry and persist rows + derived title.
            await runTurn("first prompt title seed");
            assert.equal(ingestRowsCalls, 1, "SQLite failure in snapFlush must trigger ingestRowsNow retry");
            assert.ok(calls >= 2, "underlying ingestSession must have been retried");
            const db = UnifiedStore.open(path.join(dir, "index.db"));
            try {
                assert.ok(db.getRefs(id).length >= 1, "retry must persist refs to SQLite");
                const row = db.getSessionRow(id);
                assert.ok(row && JSON.parse(row.metaJson).title, "turn 1 derived title must be persisted");
            } finally {
                db.close();
            }

            // Turn 2: steady-state with healthy SQLite write and unchanged title/metadata MUST skip duplicate ingestRowsNow.
            session.meta.title = "stable title";
            await runTurn("first prompt title seed");
            ingestRowsCalls = 0;
            await runTurn("first prompt title seed");
            assert.equal(ingestRowsCalls, 0, "healthy steady-state turn must skip duplicate ingestRowsNow");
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
