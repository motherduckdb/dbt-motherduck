from threading import Lock
from types import SimpleNamespace

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.motherduck.impl import MotherDuckAdapter


def make_adapter(has_triggers_function=True):
    adapter = object.__new__(MotherDuckAdapter)
    adapter._supports_triggers = None
    adapter._supports_triggers_lock = Lock()
    adapter._mv_merge_claims = {}
    adapter._mv_merge_claims_lock = Lock()
    calls = []

    def execute(sql, fetch=False):
        calls.append(sql)
        return None, SimpleNamespace(rows=[(1 if has_triggers_function else 0,)])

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
