from threading import Lock
from types import SimpleNamespace

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.motherduck.impl import MotherDuckAdapter


def make_adapter(version_text):
    adapter = object.__new__(MotherDuckAdapter)
    adapter._duckdb_version = None
    adapter._duckdb_version_lock = Lock()
    adapter._mv_merge_claims = {}
    adapter._mv_merge_claims_lock = Lock()
    calls = []

    def execute(sql, fetch=False):
        calls.append(sql)
        return None, SimpleNamespace(rows=[(version_text,)])

    adapter.execute = execute
    return adapter, calls


@pytest.mark.parametrize(
    "text, version, triggers, multiple_merge",
    [
        ("PostgreSQL 18.2 on MotherDuck running DuckDB v2.0.1", "2.0.1", True, False),
        ("PostgreSQL 18.2 on MotherDuck running DuckDB v1.5.3", "1.5.3", False, False),
        (
            "PostgreSQL 18.2 on MotherDuck running DuckDB v2.1.0-dev42",
            "2.1.0",
            True,
            True,
        ),
    ],
)
def test_duckdb_version_from_server(text, version, triggers, multiple_merge):
    adapter, calls = make_adapter(text)
    assert adapter.duckdb_version() == version
    assert adapter.supports_triggers() is triggers
    assert adapter.supports_multiple_merge_triggers() is multiple_merge
    assert calls == ["SELECT version()"]


def test_unparseable_version_errors():
    adapter, _ = make_adapter("PostgreSQL 18.2")
    with pytest.raises(DbtRuntimeError, match="Unable to determine the DuckDB version"):
        adapter.duckdb_version()


def test_require_triggers_names_the_server_version():
    adapter, _ = make_adapter("PostgreSQL 18.2 on MotherDuck running DuckDB v1.5.3")
    with pytest.raises(DbtRuntimeError, match=r"DuckDB 1\.5\.3"):
        adapter.require_triggers("materialized_view")


def test_first_view_keeps_a_merge_upstream():
    adapter, _ = make_adapter("")
    assert adapter.claim_mv_merge_upstream("db.s.orders", "db.s.a") is None
    assert adapter.claim_mv_merge_upstream("db.s.orders", "db.s.a") is None
    assert adapter.claim_mv_merge_upstream("db.s.orders", "db.s.b") == "db.s.a"
    assert adapter.claim_mv_merge_upstream("db.s.other", "db.s.b") is None
