import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { SelfGraph, SQLiteStore } from "../src/index.js";
import { tempDir } from "./helpers.js";

const dir = tempDir("sg-sqlite-blocks-");

it.skipIf(!process.getBuiltinModule?.("node:sqlite"))("writes and keys many entities in blocks", async () => {
  const store = new SQLiteStore(join(dir, "graph.sqlite"));
  await using g = new SelfGraph(store, { namespace: "sq" });
  await g.initialize();
  const internal = store as unknown as { execute(sql: string, params?: unknown[]): unknown };
  const execute = vi.spyOn(internal, "execute");
  const entities = ["Person", "Company"].flatMap((type) =>
    Array.from({ length: 300 }, (_, i) => ({ type, name: `${type} ${i}` })),
  );
  await g.insert.facts({ entities });
  expect(execute.mock.calls.filter(([sql]) => /^(INSERT|DELETE)/.test(sql)).length).toBeLessThan(60);
  const count = (table: string) => internal.execute(`SELECT count(DISTINCT id) AS n FROM ${table}`) as { n: number }[];
  const counts = ["entity_keys", "entity_terms_v5", "entity_terms_v5_dirty"].map((table) => count(table)[0]!.n);
  expect(counts).toEqual([600, 600, 0]);
  expect((await g.entities.find("Company 299", { limit: 1 })).map((m) => m.entity.id)).toEqual(["company:company-299"]);
  await g.insert.text("Ann works at Acme.", { source_id: "a.md" });
  expect((await g.search("Acme")).hits).not.toEqual([]);
  expect(internal.execute("PRAGMA wal_autocheckpoint")).toEqual([{ wal_autocheckpoint: 2048 }]);
});
