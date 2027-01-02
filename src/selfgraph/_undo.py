from __future__ import annotations

from collections.abc import Collection, Mapping
from functools import partial
from typing import Any

from . import _ops
from ._serde import (
    L_ENTITY,
    L_EVIDENCE,
    L_PROFILE,
    L_SOURCE_VERSION,
    L_TRACE,
    R_HAS_VERSION,
    _dumps,
    _stored_json,
    child_edge_id,
)
from .ids import lower
from .protocols import GraphPrimitives

_ENDED = ("invalidated_at", "invalidated_by", "invalidated_known_at")
_FACTS = ("relation", "preference", "decision")


async def undo_stopped(runner: GraphPrimitives, ns: str, source_id: str) -> set[str] | None:
    """Take back what stopped replacements of a source left of its facts, as a transactional store does by itself.

    Every row a write makes or ends holds the time of that write, which the unfinished version keeps, so the rows are
    found by it. A fact another write stated since stays. Entities and the evidence on them stay too: the versions
    still list them, so the next write withdraws what it does not state. Each step can be cut off and run again.

    @param runner (GraphPrimitives): graph runner.
    @param ns (str): namespace.
    @param source_id (str): the source being replaced.
    @return (set[str] | None): the ids whose evidence or versions changed, or None when no stopped write kept its time.
    """
    rows = await _ops._version_nodes(runner, ns, source_id)
    times = {row["unfinished_at"] for row in rows if row.get("unfinished") and row.get("unfinished_at")}
    if not times:
        return None
    touched: set[str] = set()
    for at in sorted(times, reverse=True):
        for label in (L_ENTITY, L_PROFILE):
            touched |= await _undo_edges(runner, ns, label, at)
        touched |= await _undo_evidence(runner, ns, source_id, at, await _undo_decisions(runner, ns, at))
        rows = await _undo_versions(runner, ns, rows, at)
    return touched


async def _undo_edges(runner: GraphPrimitives, ns: str, label: str, at: str) -> set[str]:
    """Delete the relation or preference versions a write made, and make current again what it ended.

    What ended one of its facts since would have ended the fact it replaced instead, so that one takes over the end.

    @param runner (GraphPrimitives): graph runner.
    @param ns (str): namespace.
    @param label (str): the label the edges start at, L_ENTITY for relations and L_PROFILE for preferences.
    @param at (str): the time of the write.
    @return (set[str]): the ids it made or ended.
    """
    versions = await _touched_edges(runner, ns, label, at)
    newest = {rid: edges[-1]["props"] for rid, edges in versions.items()}
    since = await _stated_since(runner, ns, versions, at)
    doomed = {
        rid
        for rid, props in newest.items()
        if props["created_at"] == at
        and not (rid in since and (props["is_current"] or (props.get("invalidated_known_at") or "") > at))
    }
    ends = {
        rid: {key: newest[rid].get(key) for key in _ENDED}
        for rid in doomed
        if (newest[rid].get("invalidated_known_at") or "") > at
    }
    before, after = [], []
    for rid, edges in versions.items():
        left = [edge for edge in edges if rid not in doomed or edge["props"]["created_at"] != at]
        props = _reopened(left[-1]["props"], rid in doomed, at, doomed, ends, newest) if left else None
        if props is not None:
            row = (left[-1]["type"], left[-1]["from_id"], left[-1]["to_id"], props)
            (before if rid in doomed or not props["is_current"] else after).append(row)
    if before:
        await runner.create_edges(ns, label, L_ENTITY, before)
    for rid in sorted(doomed):
        made = [_ops._revision(edge) for edge in versions[rid] if edge["props"]["created_at"] == at]
        await runner.delete_edges(ns, rid, None if len(made) == len(versions[rid]) else made)
    if after:
        await runner.create_edges(ns, label, L_ENTITY, after)
    if label == L_PROFILE:
        await _settle_kept(runner, ns, {rid: versions[rid] for rid in versions.keys() - doomed}, at)
    return set(versions)


async def _settle_kept(runner: GraphPrimitives, ns: str, kept: Mapping[str, list[dict]], at: str) -> None:
    """Settle the preferences of a write that stay with the opposite stances it did not end. @return (None): nothing."""
    for rid in sorted(kept):
        newest = kept[rid][-1]
        if newest["props"]["is_current"] and any(edge["props"]["created_at"] == at for edge in kept[rid]):
            await _ops._settle_preference(runner, ns, _ops._preference_of(newest))


async def _touched_edges(runner: GraphPrimitives, ns: str, label: str, at: str) -> dict[str, list[dict]]:
    """Read the versions of what a write made or ended, and of what its facts ended since. @return (dict): by id."""
    kind, keep = ("relation", _ops._is_relation_type) if label == L_ENTITY else ("preference", _ops._is_preference_type)

    async def matching(**equals: str) -> set[str]:
        fetch = partial(runner.match_edges, ns, from_label=label, to_label=L_ENTITY, equals=equals)
        return {edge["props"]["id"] for edge in await _ops._paged(fetch, page=_ops._BATCH) if keep(edge["type"])}

    made = await matching(created_at=at)
    ids = made | await matching(invalidated_known_at=at)
    for rid in sorted(made):
        ids |= await matching(invalidated_by=rid)
    versions = await _ops._relation_versions(runner, ns, sorted(ids), kind)
    return {rid: sorted(edges, key=_ops._revision) for rid, edges in versions.items()}


def _reopened(
    props: dict[str, Any],
    remade: bool,
    at: str,
    doomed: Collection[str],
    ends: Mapping[str, dict[str, Any]],
    touched: Collection[str],
) -> dict[str, Any] | None:
    """Give the newest version left of a fact as it was before a write.

    @param props (dict[str, Any]): the version's properties.
    @param remade (bool): the write made a later version of the same fact, which goes.
    @param at (str): the time of the write.
    @param doomed (Collection[str]): the ids whose versions of the write go.
    @param ends (Mapping[str, dict[str, Any]]): what ended each of those since.
    @param touched (Collection[str]): every id the write made or ended.
    @return (dict[str, Any] | None): the properties to store, or None when the write did not end the version.
    """
    if props["is_current"]:
        return None
    by = props.get("invalidated_by")
    if remade and props.get("invalidated_at") is None:
        end = ends.get(props["id"], {})
    else:
        known = props.get("invalidated_known_at") or ""
        if known < at or props["created_at"] == at or (by not in doomed and (known > at or by in touched)):
            return None
        end = ends.get(by or "", {})
    cleared = {key: None for key in (*_ENDED, "invalidated_reason") if key in props}
    return {**props, **cleared, **_recertified(props, at), **end, "is_current": not end}


def _recertified(props: Mapping[str, Any], at: str) -> dict[str, Any]:
    """Open the certification a write ended again. @return (dict[str, Any]): the properties, if any."""
    history = _stored_json(props, "certifications_json", [], list)
    if not history or history[-1].get("until") != at:
        return {}
    last = {**history[-1], "until": None}
    certifications = _dumps([*history[:-1], last])
    return {"certified_at": last["at"], "certified_by": last["by"], "certifications_json": certifications}


async def _stated_since(runner: GraphPrimitives, ns: str, ids: Collection[str], at: str) -> set[str]:
    """List the facts another write stated after a write, by their evidence. @return (set[str]): their ids."""
    rows = await _ops._nodes_where(runner, ns, L_EVIDENCE, "target_id", sorted(ids))
    return {
        row["target_id"]
        for row in rows
        if (row.get("created_at") or "") > at or any((said or "") > at for _, said in _ops.stated_starts(row))
    }


async def _undo_decisions(runner: GraphPrimitives, ns: str, at: str) -> set[str]:
    """Delete the decisions a write made, and give back the status of those it only changed.

    @param runner (GraphPrimitives): graph runner.
    @param ns (str): namespace.
    @param at (str): the time of the write.
    @return (set[str]): the ids of the decisions it made that another write changed since, which stay.
    """
    made = await _ops._paged(partial(runner.match_nodes, ns, L_TRACE, equals={"created_at": at}), page=_ops._BATCH)
    changed = await _ops._paged(partial(runner.match_nodes, ns, L_TRACE, equals={"updated_at": at}), page=_ops._BATCH)
    kept = {row["id"] for row in made if row["updated_at"] != at}
    others = await _stated_since(runner, ns, [row["id"] for row in changed], at)
    gone: dict[str, Collection[str]] = {}
    for row in changed:
        if row["id"] in others:
            kept.add(row["id"])
        elif row["created_at"] == at:
            gone[row["id"]] = ()
        else:
            history = _stored_json(row, "status_history_json", [], list)
            if history and history[-1]["at"] == at:
                back = {"status": history[-1]["status"], "status_history_json": _dumps(history[:-1])}
                await runner.upsert_node(ns, L_TRACE, row["id"], {**row, **back})
    await _ops._delete_traces(runner, ns, gone)
    return kept


async def _undo_evidence(runner: GraphPrimitives, ns: str, source_id: str, at: str, kept: Collection[str]) -> set[str]:
    """Delete the evidence a write recorded on facts, and drop from older records what it noted there.

    @param runner (GraphPrimitives): graph runner.
    @param ns (str): namespace.
    @param source_id (str): the source of the write.
    @param at (str): the time of the write.
    @param kept (Collection[str]): the ids whose evidence stays.
    @return (set[str]): the ids that lost evidence.
    """
    fetch = partial(runner.match_nodes, ns, L_EVIDENCE, equals={"source_id": source_id})
    rows = [
        row
        for row in await _ops._paged(fetch, page=_ops._BATCH)
        if lower(row["target_id"].partition(":")[0]) in _FACTS and row["target_id"] not in kept
    ]
    gone = {row["id"]: row["target_id"] for row in rows if row.get("created_at") == at}
    changed = []
    for row in rows:
        held = _ops.evidence_values(row)
        values = {
            **held,
            "starts": [said for said in held.get("starts", []) if said[1] != at],
            **{key: [when for when in held.get(key, []) if when != at] for key in ("dropped", "returned")},
        }
        values = {key: value for key, value in values.items() if value or key not in ("starts", "dropped", "returned")}
        if row["id"] not in gone and values != held:
            changed.append((row["id"], {**row, "values_json": _dumps(values)}))
    for batch in _ops._batches(changed):
        await runner.upsert_nodes(ns, L_EVIDENCE, batch)
    for batch in _ops._batches(list(gone)):
        await runner.delete_nodes(ns, L_EVIDENCE, batch)
    return set(gone.values())


async def _undo_versions(runner: GraphPrimitives, ns: str, rows: list[dict], at: str) -> list[dict]:
    """Take a write out of the replacements of a source's versions, and unlink the version only it made.

    @param runner (GraphPrimitives): graph runner.
    @param ns (str): namespace.
    @param rows (list[dict]): every version row of the source.
    @param at (str): the time of the write.
    @return (list[dict]): the rows as stored now.
    """
    out, changed = [], []
    for row in rows:
        if _ops.never_took_effect(row) and row["unfinished_at"] == at:
            await runner.delete_edges(ns, child_edge_id(R_HAS_VERSION, row["id"]))
        held = _stored_json(row, "replacements_json", [], list)
        history = [
            {**{key: value for key, value in entry.items() if key != "valid_until"}, "until": None}
            if entry.get("until") == at
            else entry
            for entry in held
            if entry["known_at"] != at
        ]
        if history != held:
            last = history[-1] if history and history[-1]["until"] is None else {}
            ended = {"replaced_at": last.get("at"), "replaced_by": last.get("by")}
            row = {**row, **ended, "replacements_json": _dumps(history)}
            changed.append((row["id"], row))
        out.append(row)
    if changed:
        await runner.upsert_nodes(ns, L_SOURCE_VERSION, changed)
    return out
