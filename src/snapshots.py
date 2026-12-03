"""Pure helpers for reasoning about Iceberg snapshot history (no Spark needed)."""
from typing import Iterable, Mapping

# Snapshot operations that do not change the table's logical content, or only add rows.
SAFE_OPERATIONS = {"append", "replace"}   # replace = compaction/rewrite


def walk_snapshot_chain(rows: Iterable[Mapping], last_id: int, cur_id: int):
    """Return the snapshots committed after `last_id` up to `cur_id`, oldest first.

    `rows` are dicts with snapshot_id, parent_id, operation.
    Returns None when the history cannot be traced from cur_id back to last_id, which
    happens when snapshots were expired or the table history was rewritten.
    """
    by_id = {r["snapshot_id"]: r for r in rows}
    chain = []
    sid = cur_id
    while sid is not None and sid != last_id:
        row = by_id.get(sid)
        if row is None:
            return None
        chain.append(row)
        sid = row["parent_id"]
    if sid != last_id:
        return None
    chain.reverse()
    return chain


def has_mutation(chain: Iterable[Mapping]) -> bool:
    """True if any snapshot may have updated or deleted existing rows.

    Unknown operations are treated as mutations (fail safe).
    """
    return any(r["operation"] not in SAFE_OPERATIONS for r in chain)
