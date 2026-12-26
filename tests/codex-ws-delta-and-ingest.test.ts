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
    const session = createSession(id, { protocol: "responses", upstreamOrigin: "http://127.0.0.1:1" });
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
    const clean = await runPrepareCase("codex-ingest-skip", async (s) => ({ ok: true, epoch: s.revisionEpoch }));
    assert.equal(clean.ingestCalls, 0, "matching ok flush must skip second ingestRowsNow");
    assert.equal(clean.scheduleCalls, 0, "matching ok flush must skip redundant markDirty");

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

test("shadowDigest: normalizes volatile rawResponsesItem metadata without masking semantic drift or top-level metadata", () => {
    const m1 = mkCodexMsg(1);
    const m1Echoed = mkCodexMsg(1, {
        type: "message",
        id: "msg_codex_1",
        role: "assistant",
        status: "completed",
        internal_chat_message_metadata_passthrough: {
            turn_id: "01a2b281-b857-7b61-b805-4d0f4cccaccb",
            create_time: 1798291180.2253606,
            content_item_kinds: ["unknown"],
        },
        content: [{ type: "output_text", text: "codex message 1", annotations: [], logprobs: [] }],
        phase: "commentary",
    });

    assert.deepEqual(
        describeViewDivergence({ lastMessages: [m1] }, { lastMessages: [m1Echoed] }).keys,
        [],
        "volatile rawResponsesItem metadata/passthrough must not report divergence",
    );
    assert.deepEqual(
        describeViewDivergence({ metadata: { a: 1 }, lastMessages: [m1] }, { metadata: { a: 2 }, lastMessages: [m1Echoed] }).keys,
        ["metadata"],
        "top-level session metadata must remain digested",
    );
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
            let k = 5;
            shadow.record(mkLegacy(sid, Array.from({ length: k }, (_, i) => mkCodexMsg(i))));
            const stats = (shadow as unknown as { stats: ShadowStats }).stats;
            assert.equal(stats.verifyOk, 1);

            // Rewrite stored slot 1 to the echoed Codex shape (metadata dropped, passthrough rewritten).
            const db = openSqliteDatabase(path.join(dir, "index.db")).db;
            const row = db.prepare("SELECT content_hash FROM messages WHERE session_id = ? AND msg_id = 'h_codex_1'").get(sid) as { content_hash: string };
            assert.ok(row);
            db.prepare("UPDATE content SET bytes = ? WHERE hash = ?")
                .run(Buffer.from(JSON.stringify(m1Echoed), "utf8"), row.content_hash);
            db.close();

            for (let i = 0; i < 20; i++) {
                k += 1;
                shadow.record(mkLegacy(sid, Array.from({ length: k }, (_, j) => mkCodexMsg(j))));
            }
            assert.equal(stats.verifyDrift, 0, "volatile rawResponsesItem metadata churn must not trigger DIGEST DRIFT");
            assert.ok(stats.deltaIngests > 0, "watermark stays intact so delta fast path keeps running");

            // Negative case: a semantic rawResponsesItem change must still trigger drift.
            const db2 = openSqliteDatabase(path.join(dir, "index.db")).db;
            const bad = mkCodexMsg(1, { ...(m1Echoed as unknown as { rawResponsesItem: Record<string, unknown> }).rawResponsesItem, status: "incomplete" });
            db2.prepare("UPDATE content SET bytes = ? WHERE hash = ?")
                .run(Buffer.from(JSON.stringify(bad), "utf8"), row.content_hash);
            db2.close();

            for (let i = 0; i < 20; i++) {
                k += 1;
                shadow.record(mkLegacy(sid, Array.from({ length: k }, (_, j) => mkCodexMsg(j))));
            }
            assert.equal(stats.verifyDrift, 1, "semantic rawResponsesItem change must still trigger DIGEST DRIFT");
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
