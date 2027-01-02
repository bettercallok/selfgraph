import { dumps, loadsStored } from "./internal/json.js";
import { comparePy, deepEqual } from "./internal/py.js";
import { childEdgeId, L_ENTITY, L_EVIDENCE, L_PROFILE, L_SOURCE_VERSION, L_TRACE, R_HAS_VERSION } from "./labels.js";
import * as ops from "./ops.js";
import type { EdgeRow, EdgeWrite, GraphPrimitives, NodeRow, Props } from "./protocols.js";

const ENDED = ["invalidated_at", "invalidated_by", "invalidated_known_at"] as const;
const FACTS = new Set(["relation", "preference", "decision"]);
const NOTED = ["starts", "dropped", "returned"] as const;

const sorted = (ids: Iterable<string>): string[] => [...ids].sort(comparePy);
const nodesOf = (runner: GraphPrimitives, ns: string, label: string, equals: Props): Promise<Props[]> =>
  ops.scan(ops.nodeListing(runner, ns, label, { equals }));
const after = (time: unknown, at: string): boolean => comparePy((time ?? "") as string, at) > 0;

/**
 * Take back what stopped replacements of a source left of its facts, as a transactional store does by itself.
 *
 * Every row a write makes or ends holds the time of that write, which the unfinished version keeps, so the rows are
 * found by it. A fact another write stated since stays. Entities and the evidence on them stay too: the versions
 * still list them, so the next write withdraws what it does not state. Each step can be cut off and run again.
 *
 * @param runner (GraphPrimitives): graph runner.
 * @param ns (string): namespace.
 * @param sourceId (string): the source being replaced.
 * @return (Set<string> | null): the ids whose evidence or versions changed, or null when no stopped write kept its time.
 */
export async function undoStopped(runner: GraphPrimitives, ns: string, sourceId: string): Promise<Set<string> | null> {
  let rows = await ops.versionNodes(runner, ns, sourceId);
  const times = new Set(
    rows.filter((row) => row.unfinished && row.unfinished_at).map((r) => r.unfinished_at as string),
  );
  if (!times.size) return null;
  const touched = new Set<string>();
  for (const at of sorted(times).reverse()) {
    for (const label of [L_ENTITY, L_PROFILE]) {
      for (const id of await undoEdges(runner, ns, label, at)) touched.add(id);
    }
    const kept = await undoDecisions(runner, ns, at);
    for (const id of await undoEvidence(runner, ns, sourceId, at, kept)) touched.add(id);
    rows = await undoVersions(runner, ns, rows, at);
  }
  return touched;
}

/**
 * Delete the relation or preference versions a write made, and make current again what it ended.
 *
 * What ended one of its facts since would have ended the fact it replaced instead, so that one takes over the end.
 *
 * @param runner (GraphPrimitives): graph runner.
 * @param ns (string): namespace.
 * @param label (string): the label the edges start at, L_ENTITY for relations and L_PROFILE for preferences.
 * @param at (string): the time of the write.
 * @return (string[]): the ids it made or ended.
 */
async function undoEdges(runner: GraphPrimitives, ns: string, label: string, at: string): Promise<string[]> {
  const versions = await touchedEdges(runner, ns, label, at);
  const newest = new Map([...versions].map(([rid, edges]) => [rid, edges.at(-1)!.props]));
  const since = await statedSince(runner, ns, versions.keys(), at);
  const doomed = new Set<string>();
  const ends = new Map<string, Props>();
  for (const [rid, props] of newest) {
    const ended = after(props.invalidated_known_at, at);
    if (props.created_at !== at || (since.has(rid) && (props.is_current || ended))) continue;
    doomed.add(rid);
    if (ended) ends.set(rid, Object.fromEntries(ENDED.map((key) => [key, props[key] ?? null])));
  }
  const first: EdgeWrite[] = [];
  const last: EdgeWrite[] = [];
  for (const [rid, edges] of versions) {
    const left = edges.filter((edge) => !doomed.has(rid) || edge.props.created_at !== at).at(-1);
    const props = left === undefined ? null : reopened(left.props, doomed.has(rid), at, { doomed, ends, newest });
    if (left === undefined || props === null) continue;
    (doomed.has(rid) || !props.is_current ? first : last).push([left.type, left.from_id, left.to_id, props]);
  }
  if (first.length) await runner.createEdges(ns, label, L_ENTITY, first);
  for (const rid of sorted(doomed)) {
    const edges = versions.get(rid)!;
    const made = edges.filter((edge) => edge.props.created_at === at).map(ops.revisionOf);
    await (made.length === edges.length ? runner.deleteEdges(ns, rid) : runner.deleteEdges(ns, rid, made));
  }
  if (last.length) await runner.createEdges(ns, label, L_ENTITY, last);
  if (label === L_PROFILE)
    await settleKept(
      runner,
      ns,
      [...versions].filter(([rid]) => !doomed.has(rid)),
      at,
    );
  return [...versions.keys()];
}

/** Settle the preferences of a write that stay with the opposite stances it did not end. */
async function settleKept(
  runner: GraphPrimitives,
  ns: string,
  kept: Array<[string, EdgeRow[]]>,
  at: string,
): Promise<void> {
  for (const [, edges] of kept.sort(([a], [b]) => comparePy(a, b))) {
    const newest = edges.at(-1)!;
    if (!newest.props.is_current || !edges.some((edge) => edge.props.created_at === at)) continue;
    await ops.settlePreference(runner, ns, ops.preferenceOf(newest));
  }
}

/** Read the versions of what a write made or ended, and of what its facts ended since, oldest first. */
async function touchedEdges(
  runner: GraphPrimitives,
  ns: string,
  label: string,
  at: string,
): Promise<Map<string, EdgeRow[]>> {
  const relations = label === L_ENTITY;
  const keep = relations ? ops.isRelationType : ops.isPreferenceType;
  const matching = async (equals: Props): Promise<string[]> =>
    (await ops.allEdges(runner, ns, { from_label: label, to_label: L_ENTITY, equals }))
      .filter((edge) => keep(edge.type))
      .map((edge) => edge.props.id as string);
  const made = await matching({ created_at: at });
  const ids = new Set([...made, ...(await matching({ invalidated_known_at: at }))]);
  for (const rid of sorted(new Set(made))) {
    for (const id of await matching({ invalidated_by: rid })) ids.add(id);
  }
  const versions = await ops.relationVersions(runner, ns, sorted(ids), relations ? "relation" : "preference");
  return new Map(
    [...versions].map(([rid, edges]) => [rid, edges.sort((a, b) => ops.revisionOf(a) - ops.revisionOf(b))]),
  );
}

/**
 * Give the newest version left of a fact as it was before a write.
 *
 * @param props (Props): the version's properties.
 * @param remade (boolean): the write made a later version of the same fact, which goes.
 * @param at (string): the time of the write.
 * @param write (object): the ids whose versions of the write go, what ended each of those since, and every id the write made or ended.
 * @return (Props | null): the properties to store, or null when the write did not end the version.
 */
function reopened(
  props: Props,
  remade: boolean,
  at: string,
  write: { doomed: ReadonlySet<string>; ends: ReadonlyMap<string, Props>; newest: ReadonlyMap<string, Props> },
): Props | null {
  if (props.is_current) return null;
  const by = (props.invalidated_by ?? "") as string;
  let ender = props.id as string;
  if (!remade || (props.invalidated_at ?? null) !== null) {
    const known = (props.invalidated_known_at ?? "") as string;
    if (comparePy(known, at) < 0 || props.created_at === at) return null;
    if (!write.doomed.has(by) && (after(known, at) || write.newest.has(by))) return null;
    ender = by;
  }
  const end = write.ends.get(ender);
  const cleared = Object.fromEntries([...ENDED, "invalidated_reason"].filter((k) => k in props).map((k) => [k, null]));
  return { ...props, ...cleared, ...recertified(props, at), ...end, is_current: end === undefined };
}

/** Open the certification a write ended again, as properties, empty when it ended none. */
function recertified(props: Props, at: string): Props {
  const history = loadsStored<Array<Record<string, string | null>>>(props, "certifications_json", [], "array");
  const open = history.at(-1);
  if (open === undefined || open.until !== at) return {};
  const certifications = dumps([...history.slice(0, -1), { ...open, until: null }]);
  return { certified_at: open.at ?? null, certified_by: open.by ?? null, certifications_json: certifications };
}

/** List the facts another write stated after a write, by their evidence. */
async function statedSince(
  runner: GraphPrimitives,
  ns: string,
  ids: Iterable<string>,
  at: string,
): Promise<Set<string>> {
  const rows = await ops.nodesWhere(runner, ns, L_EVIDENCE, "target_id", sorted(ids));
  const later = rows.filter((row) => after(row.created_at, at) || ops.statedStarts(row).some(([, t]) => after(t, at)));
  return new Set(later.map((row) => row.target_id as string));
}

/**
 * Delete the decisions a write made, and give back the status of those it only changed.
 *
 * @param runner (GraphPrimitives): graph runner.
 * @param ns (string): namespace.
 * @param at (string): the time of the write.
 * @return (Set<string>): the ids of the decisions it made that another write changed since, which stay.
 */
async function undoDecisions(runner: GraphPrimitives, ns: string, at: string): Promise<Set<string>> {
  const made = await nodesOf(runner, ns, L_TRACE, { created_at: at });
  const changed = await nodesOf(runner, ns, L_TRACE, { updated_at: at });
  const kept = new Set(made.filter((row) => row.updated_at !== at).map((row) => row.id as string));
  const changedIds = changed.map((row) => row.id as string);
  const others = await statedSince(runner, ns, changedIds, at);
  const gone = new Map<string, ReadonlySet<string>>();
  for (const row of changed) {
    const id = row.id as string;
    if (others.has(id)) kept.add(id);
    else if (row.created_at === at) gone.set(id, new Set());
    else {
      const history = loadsStored<Array<{ status: string; at: string }>>(row, "status_history_json", [], "array");
      const was = history.at(-1);
      if (was === undefined || was.at !== at) continue;
      const back = { status: was.status, status_history_json: dumps(history.slice(0, -1)) };
      await runner.upsertNode(ns, L_TRACE, id, { ...row, ...back });
    }
  }
  await ops.deleteTraces(runner, ns, gone);
  return kept;
}

/**
 * Delete the evidence a write recorded on facts, and drop from older records what it noted there.
 *
 * @param runner (GraphPrimitives): graph runner.
 * @param ns (string): namespace.
 * @param sourceId (string): the source of the write.
 * @param at (string): the time of the write.
 * @param kept (ReadonlySet<string>): the ids whose evidence stays.
 * @return (Set<string>): the ids that lost evidence.
 */
async function undoEvidence(
  runner: GraphPrimitives,
  ns: string,
  sourceId: string,
  at: string,
  kept: ReadonlySet<string>,
): Promise<Set<string>> {
  const rows = (await nodesOf(runner, ns, L_EVIDENCE, { source_id: sourceId })).filter((row) => {
    const target = row.target_id as string;
    return FACTS.has(target.split(":", 1)[0]!.toLowerCase()) && !kept.has(target);
  });
  const gone = rows.filter((row) => row.created_at === at);
  const changed: NodeRow[] = [];
  for (const row of rows) {
    if (row.created_at === at) continue;
    const held = ops.evidenceValues(row);
    const values = { ...held };
    for (const key of NOTED) {
      const left = ((held[key] ?? []) as unknown[]).filter((said) => (Array.isArray(said) ? said[1] : said) !== at);
      if (left.length) Object.assign(values, { [key]: left });
      else delete values[key];
    }
    if (!deepEqual(values, held)) changed.push([row.id as string, { ...row, values_json: dumps(values) }]);
  }
  for (const batch of ops.batches(changed)) await runner.upsertNodes(ns, L_EVIDENCE, batch);
  for (const batch of ops.batches(gone.map((row) => row.id as string))) {
    await runner.deleteNodes(ns, L_EVIDENCE, batch);
  }
  return new Set(gone.map((row) => row.target_id as string));
}

/**
 * Take a write out of the replacements of a source's versions, and unlink the version only it made.
 *
 * @param runner (GraphPrimitives): graph runner.
 * @param ns (string): namespace.
 * @param rows (Props[]): every version row of the source.
 * @param at (string): the time of the write.
 * @return (Props[]): the rows as stored now.
 */
async function undoVersions(runner: GraphPrimitives, ns: string, rows: Props[], at: string): Promise<Props[]> {
  const out: Props[] = [];
  const changed: NodeRow[] = [];
  for (const row of rows) {
    const id = row.id as string;
    if (ops.neverTookEffect(row) && row.unfinished_at === at) {
      await runner.deleteEdges(ns, childEdgeId(R_HAS_VERSION, id));
    }
    const held = loadsStored<Array<Record<string, string | null>>>(row, "replacements_json", [], "array");
    const history = held
      .filter((entry) => entry.known_at !== at)
      .map((entry) => {
        if (entry.until !== at) return entry;
        const { valid_until: _, ...open } = entry;
        return { ...open, until: null };
      });
    let now = row;
    if (!deepEqual(history, held)) {
      const last = history.at(-1);
      const open = last !== undefined && last.until === null ? last : undefined;
      const ended = { replaced_at: open?.at ?? null, replaced_by: open?.by ?? null };
      now = { ...row, ...ended, replacements_json: dumps(history) };
      changed.push([id, now]);
    }
    out.push(now);
  }
  if (changed.length) await runner.upsertNodes(ns, L_SOURCE_VERSION, changed);
  return out;
}
