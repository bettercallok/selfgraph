import asyncio

import pytest
from helpers import KUZU, EmbeddedStore

from selfgraph import StoreError

pytestmark = pytest.mark.skipif(not KUZU, reason="holds writes for one Kuzu transaction")


class Stopped(Exception):
    pass


def test_held_writes_commit_together_or_not_at_all(tmp_path):
    node = {"id": "x", "ns": "n"}

    async def scenario():
        kuzu = EmbeddedStore(str(tmp_path / "graph"))
        await kuzu.initialize()

        async def write(*ids: str, fail: bool = False) -> None:
            async with kuzu.transaction() as tx:
                tx.hold_writes()
                await tx.upsert_nodes("n", "Chunk", [(i, {**node, "id": i}) for i in ids])
                rows = [("NEXT", ids[0], i, {"id": f"e{i}", "ns": "n", "revision": 1}) for i in ids[1:]]
                await tx.create_edges("n", "Chunk", "Chunk", rows)
                await tx.create_edges("n", "Chunk", "Chunk", rows[:1])
                assert not await tx.node_exists("n", "Chunk", ids[0])
                if fail:
                    raise Stopped

        with pytest.raises(Stopped):
            await write("a", "b", fail=True)
        assert await kuzu.nodes_exist("n", "Chunk", ["a", "b"]) == set()

        plan = kuzu._plan

        def broken(conn, query):
            if "-[r:R" in query:
                raise RuntimeError("no space")
            return plan(conn, query)

        kuzu._plan = broken
        with pytest.raises(StoreError, match="no space"):
            await write("a", "b")
        kuzu._plan = plan
        assert await kuzu.nodes_exist("n", "Chunk", ["a", "b"]) == set()

        await write("a", "b", "c")
        assert await kuzu.nodes_exist("n", "Chunk", ["a", "b", "c"]) == {"a", "b", "c"}
        assert [await kuzu.count_edges("n", i) for i in ("eb", "ec")] == [1, 1]
        await kuzu.close()

    asyncio.run(scenario())


def test_a_write_group_inside_another_holds_nothing(tmp_path):
    async def scenario():
        kuzu = EmbeddedStore(str(tmp_path / "graph"))
        await kuzu.initialize()
        async with kuzu.transaction() as outer:
            async with kuzu.transaction() as tx:
                tx.hold_writes()
                await tx.upsert_node("n", "Chunk", "a", {"id": "a", "ns": "n"})
            assert await outer.node_exists("n", "Chunk", "a")
        await kuzu.close()

    asyncio.run(scenario())


def test_an_edge_written_again_after_part_of_a_group_was_committed_is_not_doubled(tmp_path, monkeypatch):
    monkeypatch.setattr("selfgraph.stores.kuzu._HELD_BYTES", 1)

    async def scenario():
        kuzu = EmbeddedStore(str(tmp_path / "graph"))
        await kuzu.initialize()
        async with kuzu.transaction() as tx:
            tx.hold_writes()
            await tx.upsert_nodes("n", "Chunk", [(i, {"id": i, "ns": "n"}) for i in ("a", "b")])
            for text in ("first", "second"):
                props = {"id": "e", "ns": "n", "revision": 1, "text": text}
                await tx.create_edges("n", "Chunk", "Chunk", [("NEXT", "a", "b", props)])
        edges = await kuzu.match_edges("n", from_label="Chunk")
        assert [edge["props"]["text"] for edge in edges] == ["second"]
        await kuzu.close()

    asyncio.run(scenario())
