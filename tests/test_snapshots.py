"""Pure-Python tests for snapshot-history reasoning (no Spark required)."""
from src.snapshots import has_mutation, walk_snapshot_chain


def snap(sid, parent, op="append"):
    return {"snapshot_id": sid, "parent_id": parent, "operation": op}


HISTORY = [snap(1, None), snap(2, 1), snap(3, 2, "replace"), snap(4, 3)]


def test_chain_is_returned_oldest_first():
    chain = walk_snapshot_chain(HISTORY, last_id=1, cur_id=4)
    assert [r["snapshot_id"] for r in chain] == [2, 3, 4]


def test_single_step_chain():
    assert [r["snapshot_id"] for r in walk_snapshot_chain(HISTORY, 3, 4)] == [4]


def test_expired_checkpoint_returns_none():
    expired = [snap(3, 2, "replace"), snap(4, 3)]          # snapshots 1 and 2 were expired
    assert walk_snapshot_chain(expired, last_id=1, cur_id=4) is None


def test_checkpoint_not_an_ancestor_returns_none():
    branch = [snap(1, None), snap(2, 1), snap(5, None)]
    assert walk_snapshot_chain(branch, last_id=2, cur_id=5) is None


def test_append_and_compaction_are_not_mutations():
    assert not has_mutation(walk_snapshot_chain(HISTORY, 1, 4))


def test_overwrite_and_delete_are_mutations():
    assert has_mutation([snap(2, 1, "overwrite")])
    assert has_mutation([snap(2, 1, "delete")])


def test_unknown_operation_is_treated_as_mutation():
    assert has_mutation([snap(2, 1, "something-new")])
