import time
from concurrent.futures import ThreadPoolExecutor
from threading import Lock, RLock
from types import SimpleNamespace

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.motherduck.impl import MotherDuckAdapter


def make_adapter(has_triggers_function=True, mv_trigger_rows=()):
    adapter = object.__new__(MotherDuckAdapter)
    adapter._supports_triggers = None
    adapter._mv_triggers_exist = None
    adapter._mv_trigger_state_lock = RLock()
    adapter._mv_merge_claims = {}
    adapter._mv_merge_claims_lock = Lock()
    calls = []

    def execute(sql, fetch=False):
        calls.append(sql)
        if "duckdb_functions()" in sql:
            return None, SimpleNamespace(rows=[(1 if has_triggers_function else 0,)])
        time.sleep(0.01)  # widen the window for concurrent callers
        return None, SimpleNamespace(rows=list(mv_trigger_rows))

    adapter.execute = execute
    return adapter, calls


@pytest.mark.parametrize("has_function", [True, False])
def test_supports_triggers_looks_up_duckdb_triggers(has_function):
    adapter, calls = make_adapter(has_function)
    assert adapter.supports_triggers() is has_function
    assert adapter.supports_triggers() is has_function
    assert len(calls) == 1
    assert "duckdb_functions()" in calls[0] and "'duckdb_triggers'" in calls[0]


def test_require_triggers_errors_without_triggers():
    adapter, _ = make_adapter(False)
    with pytest.raises(DbtRuntimeError, match=r"requires DuckDB 2\.0 or later"):
        adapter.require_triggers("materialized_view")


def test_first_view_keeps_a_merge_upstream():
    adapter, _ = make_adapter()
    assert adapter.claim_mv_merge_upstream("db.s.orders", "db.s.a") is None
    assert adapter.claim_mv_merge_upstream("db.s.orders", "db.s.a") is None
    assert adapter.claim_mv_merge_upstream("db.s.orders", "db.s.b") == "db.s.a"
    assert adapter.claim_mv_merge_upstream("db.s.other", "db.s.b") is None


def trigger_lookups(calls):
    return [sql for sql in calls if "FROM duckdb_triggers()" in sql]


def test_no_mv_triggers_looks_once():
    adapter, calls = make_adapter()
    assert [adapter.mv_triggers_may_exist() for _ in range(5)] == [False] * 5
    assert len(trigger_lookups(calls)) == 1
    assert len(calls) == 2


def test_existing_mv_triggers():
    adapter, calls = make_adapter(mv_trigger_rows=[(1,)])
    assert adapter.mv_triggers_may_exist()
    assert adapter.mv_triggers_may_exist()
    assert len(trigger_lookups(calls)) == 1


def test_old_duckdb_never_queries_duckdb_triggers():
    adapter, calls = make_adapter(has_triggers_function=False)
    assert not adapter.mv_triggers_may_exist()
    assert trigger_lookups(calls) == []
    assert len(calls) == 1


def test_creating_triggers_turns_it_on():
    adapter, calls = make_adapter()
    assert not adapter.mv_triggers_may_exist()
    assert adapter.note_mv_triggers_created() == ""
    assert adapter.mv_triggers_may_exist()
    assert len(trigger_lookups(calls)) == 1


def test_noted_before_first_lookup_skips_it():
    adapter, calls = make_adapter()
    adapter.note_mv_triggers_created()
    assert adapter.mv_triggers_may_exist()
    assert trigger_lookups(calls) == []


def test_threads_share_one_lookup():
    adapter, calls = make_adapter(mv_trigger_rows=[(1,)])
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: adapter.mv_triggers_may_exist(), range(32)))
    assert all(results)
    assert len(calls) == 2
