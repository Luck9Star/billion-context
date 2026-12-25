// #8486: summary egress dispatches with forceDirect, so a withFetchTransport
// stub is no longer reached. Tests that fake an upstream route it through
// globalThis.fetch instead (same signature as withFetchTransport).
import type { FetchOptions } from "../src/fetch-util.js";

export async function stubFetch<T>(fake: (url: string, options: FetchOptions) => Promise<Response>, run: () => T): Promise<T> {
    const original = globalThis.fetch;
    globalThis.fetch = fake as unknown as typeof fetch;
    try { return await run(); }
    finally { globalThis.fetch = original; }
}
