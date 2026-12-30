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

  const seeded = async () => {
    const store = new KuzuStore(tempKuzu("sg-held-seeded-"));
    await store.initialize();
    await store.upsertNodes("n", "Chunk", ["a", "b", "c"].map(node));
    const props = { id: "e", ns: "n", revision: 1, is_current: true, text: "stored" };
    await store.createEdges("n", "Chunk", "Chunk", [["NEXT", "a", "b", props]]);
    return store;
  };

  it("delete and change nothing when the group fails", async () => {
    const store = await seeded();
    const change = (fail: boolean) =>
      store.transaction(async (tx) => {
        tx.holdWrites?.();
        await tx.updateCurrentEdge("n", "e", { text: "changed" });
        await tx.createEdge("n", "NEXT", "Chunk", "b", "Chunk", "a", { id: "new", ns: "n", revision: 1 });
        await tx.deleteNodes("n", "Chunk", ["c"]);
        await tx.upsertNodes("n", "Chunk", [node("d")]);
        await tx.deleteEdges("n", "e");
        if (fail) throw new Error("stopped");
      });
    const stored = async () => {
      const edges = await store.matchEdges("n", { from_label: "Chunk" });
      const nodes = await store.nodesExist("n", "Chunk", ["a", "b", "c", "d"]);
      return [[...nodes].sort(), Object.fromEntries(edges.map(({ props }) => [props.id, props.text ?? null]))];
    };
    await expect(change(true)).rejects.toThrow("stopped");
    expect(await stored()).toEqual([["a", "b", "c"], { e: "stored" }]);
    await change(false);
    expect(await stored()).toEqual([["a", "b", "d"], { new: null }]);
    await store.close();
  });

  it("run deletes and writes of one record in order", async () => {
    const store = await seeded();
    const props = { id: "x", ns: "n", revision: 1 };
    await store.transaction(async (tx) => {
      tx.holdWrites?.();
      await tx.deleteNodes("n", "Chunk", ["c"]);
      await tx.upsertNodes("n", "Chunk", ["c", "d"].map(node));
      await tx.createEdge("n", "NEXT", "Chunk", "a", "Chunk", "b", props);
      await tx.createEdges("n", "Chunk", "Chunk", [["NEXT", "a", "b", { ...props, text: "again" }]]);
    });
    expect(await store.nodesExist("n", "Chunk", ["c", "d"])).toEqual(new Set(["c", "d"]));
    const edges = await store.matchEdges("n", { from_label: "Chunk", equals: { id: "x" } });
    expect(edges.map((edge) => edge.props.text)).toEqual(["again"]);
    await store.close();
  });

  it("keep the last update of an edge when is_current is null between", async () => {
    const store = await seeded();
    await store.transaction(async (tx) => {
      tx.holdWrites?.();
      for (const is_current of [true, null, false]) {
        const props = { id: "e", ns: "n", revision: 1, is_current, text: `text ${is_current}` };
        await tx.createEdges("n", "Chunk", "Chunk", [["NEXT", "a", "b", props]]);
      }
    });
    const edges = await store.matchEdges("n", { from_label: "Chunk" });
    expect(edges.map((edge) => edge.props.text)).toEqual(["text false"]);
    await store.close();
  });

  it("forget the edge keys the group committed", async () => {
    const limits = { ...HELD };
    const store = await seeded();
    const { pendingWrites } = store as unknown as {
      pendingWrites: { getStore(): { edges: Set<string>; absent: Set<string> } };
    };
    HELD.bytes = 1;
    try {
      await store.transaction(async (tx) => {
        tx.holdWrites?.();
        for (let i = 0; i < 20; i++) {
          await tx.createEdges("n", "Chunk", "Chunk", [["NEXT", "a", "b", { id: `e${i}`, ns: "n", revision: 1 }]]);
          const { edges, absent } = pendingWrites.getStore();
          expect([edges.size, absent.size]).toEqual([0, 0]);
        }
      });
    } finally {
      Object.assign(HELD, limits);
    }
    expect(await store.matchEdges("n", { from_label: "Chunk" })).toHaveLength(21);
    await store.close();
  });

  it("let an ordinary group find an edge it created after looking for it", async () => {
    const store = await seeded();
    await store.transaction(async (tx) => {
      expect(await tx.edgeVersions?.("n", null, null, ["late"])).toEqual([]);
      await tx.createEdge("n", "NEXT", "Chunk", "a", "Chunk", "b", { id: "late", ns: "n", revision: 1 });
      expect(await tx.edgeVersions?.("n", null, null, ["late"])).toHaveLength(1);
    });
    await store.close();
  });
});
