import time
from concurrent.futures import ThreadPoolExecutor
from threading import Lock, RLock
from types import SimpleNamespace

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.motherduck.impl import MotherDuckAdapter, _ModelHookContext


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
    claim = adapter.claim_mv_merge_upstreams
    assert claim(["db.s.orders"], "db.s.a") is None
    assert claim(["db.s.orders"], "db.s.a") is None
    assert claim(["db.s.orders"], "db.s.b") == ["db.s.orders", "db.s.a"]
    assert claim(["db.s.other"], "db.s.b") is None


def claims_adapter(committed=()):
    """`committed`: trigger prefixes whose MERGE triggers the catalog shows."""
    adapter, _ = make_adapter()
    adapter._mv_merge_triggers_committed = lambda database, prefix: prefix in committed
    return adapter


def test_failed_view_releases_its_claim():
    adapter = claims_adapter()
    claim = adapter.claim_mv_merge_upstreams
    assert claim(["orders"], "mv_a", "model.p.mv_a", "db", "dbt_mv:main:mv_a:") is None
    assert claim(["orders"], "mv_b", "model.p.mv_b") == ["orders", "mv_a"]
    adapter._release_mv_merge_claims("model.p.mv_a")
    assert claim(["orders"], "mv_b", "model.p.mv_b") is None


def test_committed_view_keeps_its_claim():
    # mv_a committed its MERGE triggers. mv_b's transaction may predate that commit and
    # miss them in the catalog, so the claim has to keep refusing it.
    adapter = claims_adapter(committed={"dbt_mv:main:mv_a:"})
    claim = adapter.claim_mv_merge_upstreams
    claim(["orders"], "mv_a", "model.p.mv_a", "db", "dbt_mv:main:mv_a:")
    adapter._release_mv_merge_claims("model.p.mv_a")
    assert claim(["orders"], "mv_b", "model.p.mv_b") == ["orders", "mv_a"]


def test_claims_are_all_or_nothing():
    # X reads a then b, Y reads b then a: whichever claims first gets both
    adapter = claims_adapter()
    claim = adapter.claim_mv_merge_upstreams
    assert claim(["a", "b"], "mv_x", "model.p.x") is None
    assert claim(["b", "a"], "mv_y", "model.p.y") == ["a", "mv_x"]
    assert adapter._mv_merge_claims == {
        "a": ("mv_x", "model.p.x", "", ""),
        "b": ("mv_x", "model.p.x", "", ""),
    }


def test_refused_view_claims_nothing():
    adapter = claims_adapter()
    claim = adapter.claim_mv_merge_upstreams
    claim(["b"], "mv_x", "model.p.x")
    assert claim(["a", "b"], "mv_y", "model.p.y") == ["b", "mv_x"]
    assert "a" not in adapter._mv_merge_claims


def connection(transaction_open):
    return SimpleNamespace(
        get_if_exists=lambda: SimpleNamespace(transaction_open=transaction_open)
    )


def test_merge_triggers_committed_reads_the_catalog():
    adapter, calls = make_adapter(
        mv_trigger_rows=[("dbt_mv:main:mv_a:insert:merge:abc-def",)]
    )
    adapter.connections = connection(transaction_open=False)
    assert adapter._mv_merge_triggers_committed("db", "dbt_mv:main:mv_a:")
    assert "starts_with(lower(trigger_name), lower('dbt_mv:main:mv_a:'))" in calls[-1]


def test_merge_triggers_not_committed_without_merge_ops():
    adapter, _ = make_adapter(
        mv_trigger_rows=[("dbt_mv:main:mv_a:insert:1_delete:abc-def",)]
    )
    adapter.connections = connection(transaction_open=False)
    assert not adapter._mv_merge_triggers_committed("db", "dbt_mv:main:mv_a:")


def test_open_transaction_means_not_committed():
    # The model failed before its commit; its own uncommitted triggers would show
    adapter, calls = make_adapter(
        mv_trigger_rows=[("dbt_mv:main:mv_a:insert:merge:abc-def",)]
    )
    adapter.connections = connection(transaction_open=True)
    assert not adapter._mv_merge_triggers_committed("db", "dbt_mv:main:mv_a:")
    assert calls == []


def test_failed_lookup_means_not_committed():
    adapter, _ = make_adapter()
    adapter.connections = connection(transaction_open=False)

    def fail(sql, fetch=False):
        raise DbtRuntimeError("current transaction is aborted")

    adapter.execute = fail
    assert not adapter._mv_merge_triggers_committed("db", "dbt_mv:main:mv_a:")


def writer_lock_adapter(rows):
    adapter, calls = make_adapter(mv_trigger_rows=rows)
    adapter._mv_triggers_exist = True
    adapter._mv_writer_locks = {}
    adapter._mv_writer_locks_lock = Lock()
    return adapter, calls


def model(resource_type="model"):
    return SimpleNamespace(
        resource_type=resource_type, database="db", schema="raw", alias="orders"
    )


def test_writer_locks_one_per_watching_view():
    adapter, calls = writer_lock_adapter(
        [
            ("dbt_mv:main:b:insert:1_delete:v",),
            ("dbt_mv:main:a:insert:merge:v",),
            ("dbt_mv:main:a:delete:merge:v",),
            ("not_dbt",),
        ]
    )
    locks = adapter._acquire_mv_writer_locks(model())
    assert sorted(adapter._mv_writer_locks) == ["dbt_mv:main:a:", "dbt_mv:main:b:"]
    # Taken in prefix order, so two writers never wait on each other
    assert locks == [
        adapter._mv_writer_locks["dbt_mv:main:a:"],
        adapter._mv_writer_locks["dbt_mv:main:b:"],
    ]
    assert all(lock.locked() for lock in locks)
    assert "lower(table_name) = lower('orders')" in calls[-1]
    adapter._release_locks(locks)
    assert not any(lock.locked() for lock in locks)


def test_tests_take_no_writer_locks():
    adapter, calls = writer_lock_adapter([("dbt_mv:main:a:insert:merge:v",)])
    assert adapter._acquire_mv_writer_locks(model("test")) == []
    assert calls == []


def test_writers_of_one_view_run_one_at_a_time():
    adapter, _ = writer_lock_adapter([("dbt_mv:main:a:insert:merge:v",)])
    first = adapter._acquire_mv_writer_locks(model())
    with ThreadPoolExecutor(max_workers=1) as pool:
        second = pool.submit(adapter._acquire_mv_writer_locks, model())
        time.sleep(0.05)
        assert not second.done()
        adapter._release_locks(first)
        adapter._release_locks(second.result(timeout=5))


def test_post_model_hook_releases_locks_and_claims():
    adapter, _ = writer_lock_adapter([("dbt_mv:main:a:insert:merge:v",)])
    adapter._mv_merge_triggers_committed = lambda database, prefix: False
    adapter.connections = SimpleNamespace(
        invocation_canceled=SimpleNamespace(is_set=lambda: False)
    )
    node = SimpleNamespace(**vars(model()), unique_id="model.p.orders")
    locks = adapter._acquire_mv_writer_locks(node)
    adapter.claim_mv_merge_upstreams(["u"], "mv", "model.p.orders", "db", "p:")
    context = _ModelHookContext(staging=None, mv_writer_locks=locks)
    adapter.post_model_hook(SimpleNamespace(model=node), context)
    assert not any(lock.locked() for lock in locks)
    assert adapter._mv_merge_claims == {}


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
