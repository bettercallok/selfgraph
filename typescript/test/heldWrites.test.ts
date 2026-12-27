import { describe, expect, it } from "vitest";
import { KuzuStore } from "../src/index.js";
import { HELD } from "../src/stores/kuzu.js";
import { tempKuzu } from "./helpers.js";

describe("held Kuzu writes", () => {
  const path = tempKuzu("sg-held-");
  const node = (id: string) => [id, { id, ns: "n" }] as const;

  it("commit together or not at all, and are not held inside another write group", async () => {
    const store = new KuzuStore(path);
    await store.initialize();
    const write = (ids: string[], fail = false) =>
      store.transaction(async (tx) => {
        tx.holdWrites?.();
        await tx.upsertNodes("n", "Chunk", ids.map(node));
        const rows = ids.slice(1).map((id) => ["NEXT", ids[0]!, id, { id: `e${id}`, ns: "n", revision: 1 }] as const);
        await tx.createEdges("n", "Chunk", "Chunk", rows);
        await tx.createEdges("n", "Chunk", "Chunk", rows.slice(0, 1));
        expect(await tx.nodeExists("n", "Chunk", ids[0]!)).toBe(false);
        if (fail) throw new Error("stopped");
      });
    await expect(write(["a", "b"], true)).rejects.toThrow("stopped");
    expect(await store.nodesExist("n", "Chunk", ["a", "b"])).toEqual(new Set());

    await expect(
      store.transaction(async (tx) => {
        tx.holdWrites?.();
        await tx.upsertNodes("n", "Chunk", [node("a")]);
        await tx.createEdges("n", "Chunk", "Chunk", [["X", "a", "a", { id: "x", ns: "n", revision: "one" }]]);
      }),
    ).rejects.toThrow("Kuzu query failed");
    expect(await store.nodeExists("n", "Chunk", "a")).toBe(false);

    await write(["a", "b", "c"]);
    expect(await store.nodesExist("n", "Chunk", ["a", "b", "c"])).toEqual(new Set(["a", "b", "c"]));
    expect(await store.matchEdges("n", { from_label: "Chunk", type: "NEXT" })).toHaveLength(2);

    await store.transaction(async (outer) => {
      await store.transaction(async (tx) => {
        tx.holdWrites?.();
        await tx.upsertNodes("n", "Chunk", [node("inner")]);
      });
      expect(await outer.nodeExists("n", "Chunk", "inner")).toBe(true);
    });
    await store.close();
  });

  it("do not double an edge written again after part of the group was committed", async () => {
    const limits = { ...HELD };
    const store = new KuzuStore(path);
    await store.initialize();
    HELD.bytes = 1;
    try {
      await store.transaction(async (tx) => {
        tx.holdWrites?.();
        await tx.upsertNodes("n", "Part", ["p", "q"].map(node));
        for (const text of ["first", "second"]) {
          const props = { id: "part", ns: "n", revision: 1, text };
          await tx.createEdges("n", "Part", "Part", [["NEXT", "p", "q", props]]);
        }
      });
    } finally {
      Object.assign(HELD, limits);
    }
    const edges = await store.matchEdges("n", { from_label: "Part" });
    expect(edges.map((edge) => edge.props.text)).toEqual(["second"]);
    await store.close();
  });
});
