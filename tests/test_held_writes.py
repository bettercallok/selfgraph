import asyncio
import itertools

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


def _node(id: str) -> tuple[str, dict]:
    return id, {"id": id, "ns": "n"}


async def _seeded(path) -> EmbeddedStore:
    kuzu = EmbeddedStore(str(path))
    await kuzu.initialize()
    await kuzu.upsert_nodes("n", "Chunk", [_node(i) for i in ("a", "b", "c")])
    props = {"id": "e", "ns": "n", "revision": 1, "is_current": True, "text": "stored"}
    await kuzu.create_edges("n", "Chunk", "Chunk", [("NEXT", "a", "b", props)])
    return kuzu


def test_a_held_group_that_fails_deletes_and_changes_nothing(tmp_path):
    async def scenario():
        kuzu = await _seeded(tmp_path / "graph")

        async def change(fail: bool) -> None:
            async with kuzu.transaction() as tx:
                tx.hold_writes()
                await tx.update_current_edge("n", "e", {"text": "changed"})
                await tx.create_edge("n", "NEXT", "Chunk", "b", "Chunk", "a", {"id": "new", "ns": "n", "revision": 1})
                await tx.delete_nodes("n", "Chunk", ["c"])
                await tx.upsert_nodes("n", "Chunk", [_node("d")])
                await tx.delete_edges("n", "e")
                if fail:
                    raise Stopped

        async def stored() -> tuple:
            edges = await kuzu.match_edges("n", from_label="Chunk")
            nodes = await kuzu.nodes_exist("n", "Chunk", ["a", "b", "c", "d"])
            return nodes, {edge["props"]["id"]: edge["props"].get("text") for edge in edges}

        with pytest.raises(Stopped):
            await change(fail=True)
        assert await stored() == ({"a", "b", "c"}, {"e": "stored"})
        await change(fail=False)
        assert await stored() == ({"a", "b", "d"}, {"new": None})
        await kuzu.close()

    asyncio.run(scenario())


def test_held_deletes_and_writes_of_one_record_run_in_order(tmp_path):
    async def scenario():
        kuzu = await _seeded(tmp_path / "graph")
        async with kuzu.transaction() as tx:
            tx.hold_writes()
            await tx.delete_nodes("n", "Chunk", ["c"])
            await tx.upsert_nodes("n", "Chunk", [_node("c"), _node("d")])
            await tx.create_edge("n", "NEXT", "Chunk", "a", "Chunk", "b", {"id": "x", "ns": "n", "revision": 1})
            again = {"id": "x", "ns": "n", "revision": 1, "text": "again"}
            await tx.create_edges("n", "Chunk", "Chunk", [("NEXT", "a", "b", again)])
        assert await kuzu.nodes_exist("n", "Chunk", ["c", "d"]) == {"c", "d"}
        edges = await kuzu.match_edges("n", from_label="Chunk", equals={"id": "x"})
        assert [edge["props"].get("text") for edge in edges] == ["again"]
        async with kuzu.transaction() as tx:
            tx.hold_writes()
            for current in (True, None, False):
                props = {"id": "e", "ns": "n", "revision": 1, "is_current": current, "text": f"text {current}"}
                await tx.create_edges("n", "Chunk", "Chunk", [("NEXT", "a", "b", props)])
            for id, rev, current in itertools.product((None, "y"), (None, 1), (None, True)):
                props = {"id": id, "ns": "n", "revision": rev, "is_current": current}
                await tx.create_edges("n", "Chunk", "Chunk", [("NULLS", "a", "b", props)])
        assert len(await kuzu.match_edges("n", from_label="Chunk", type="NULLS")) == 7
        edges = await kuzu.match_edges("n", from_label="Chunk", equals={"id": "e"})
        assert [edge["props"]["text"] for edge in edges] == ["text False"]
        await kuzu.close()

    asyncio.run(scenario())


def test_a_held_group_forgets_the_edge_keys_it_committed_and_doubles_no_edge(tmp_path, monkeypatch):
    monkeypatch.setattr("selfgraph.stores.kuzu._HELD_BYTES", 1)

    async def scenario():
        kuzu = await _seeded(tmp_path / "graph")
        async with kuzu.transaction() as tx:
            tx.hold_writes()
            for i in range(20):
                props = {"id": f"e{i % 10}", "ns": "n", "revision": 1, "text": i}
                await tx.create_edges("n", "Chunk", "Chunk", [("NEXT", "a", "b", props)])
                writes = kuzu._writes()
                assert (len(writes.edges), len(writes.absent)) == (0, 0)
        edges = await kuzu.match_edges("n", from_label="Chunk")
        assert sorted(edge["props"]["text"] for edge in edges if edge["props"]["id"] != "e") == list(range(10, 20))
        await kuzu.close()

    asyncio.run(scenario())


def test_writers_running_together_in_a_held_group_lose_and_double_nothing(tmp_path, monkeypatch):
    monkeypatch.setattr("selfgraph.stores.kuzu._HELD_BYTES", 2000)

    async def scenario():
        kuzu = await _seeded(tmp_path / "graph")
        async with kuzu.transaction() as tx:
            tx.hold_writes()

            async def write(i: int) -> None:
                await tx.upsert_nodes("n", "Chunk", [_node(f"x{i}"), _node(f"y{i}")])
                shared = {"id": f"s{i % 5}", "ns": "n", "revision": 1}
                rows = [("NEXT", f"x{i}", f"y{i}", {"id": f"e{i}", "ns": "n", "revision": 1})]
                await tx.create_edges("n", "Chunk", "Chunk", [*rows, ("NEXT", "a", "b", shared)])
                await tx.create_edge("n", "NEXT", "Chunk", "b", "Chunk", "c", {**shared, "id": f"t{i % 5}"})

            await asyncio.gather(*(write(i) for i in range(60)))
        ids = [f"{end}{i}" for i in range(60) for end in "xy"]
        assert await kuzu.nodes_exist("n", "Chunk", ids) == set(ids)
        edges = [edge["props"]["id"] for edge in await kuzu.match_edges("n", from_label="Chunk", limit=1000)]
        expected = ["e", *(f"e{i}" for i in range(60)), *(f"{kind}{i}" for i in range(5) for kind in "st")]
        assert sorted(edges) == sorted(expected)
        await kuzu.close()

    asyncio.run(scenario())


def test_a_held_group_reads_by_a_property_named_like_a_write_and_sees_what_raw_cypher_wrote(tmp_path):
    async def scenario():
        kuzu = await _seeded(tmp_path / "graph")
        async with kuzu.transaction() as tx:
            tx.hold_writes()
            for key in ("SET", "DELETE", "CREATE", "MERGE"):
                nodes = await tx.match_nodes("n", "Chunk", order_by=key)
                assert sorted(node["id"] for node in nodes) == ["a", "b", "c"]
                edges = await tx.match_edges("n", from_label="Chunk", order_by=key)
                assert [edge["props"]["id"] for edge in edges] == ["e"]
            assert await tx.edge_versions("n", None, None, ["raw"]) == []
            await tx.run_cypher(
                "MATCH (a:N {pk: $a}), (b:N {pk: $b}) "
                "CREATE (a)-[:R {sid: 'raw', ns: 'n', etype: 'NEXT', revision: 1, doc: '{}'}]->(b) "
                "CREATE (:E {pk: $k, src: $a})",
                {"a": "n\x00a", "b": "n\x00b", "k": "n\x00raw"},
            )
            props = {"id": "raw", "ns": "n", "revision": 1}
            await tx.create_edges("n", "Chunk", "Chunk", [("NEXT", "a", "b", props)])
        assert len(await kuzu.match_edges("n", from_label="Chunk")) == 2
        await kuzu.close()

    asyncio.run(scenario())
