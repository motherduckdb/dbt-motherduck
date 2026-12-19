"""The trigger-maintained materialized_view materialization.

Ported from dbt-duckdb (duckdb/dbt-duckdb#974), with the settings under config.meta.
Native MotherDuck databases accept CREATE TRIGGER; DuckLake databases still reject it.
Every class that needs triggers probes for them and skips where they're rejected;
TestMaterializedViewTriggersRejected checks the failure there.
"""

import os
import shutil

import pytest
from dbt.tests.util import run_dbt, run_dbt_and_capture, write_file

STRATEGIES = ("merge", "delete+insert")


def default_strategy(project):
    # dbt doesn't detect the DuckDB version, and 2.0.x fails writes to a table with two
    # MERGE triggers for one event, so delete+insert is always the default.
    return "delete+insert"


def triggers_supported(project):
    s = project.test_schema
    project.run_sql(f"create or replace table {s}.__dbt_mv_probe (i int)")
    project.run_sql(f"create or replace table {s}.__dbt_mv_probe_log (i int)")
    try:
        project.run_sql(
            f'create trigger "__dbt_mv_probe" after insert on {s}.__dbt_mv_probe '
            f"for each statement insert into {s}.__dbt_mv_probe_log values (1)"
        )
    except Exception as err:
        # DuckLake rejects it, with "Triggers are not yet supported" or a binder error
        # ('Catalog "..." does not exist'), depending on the MotherDuck release
        return False, str(err)
    finally:
        # DuckLake rejects DROP ... CASCADE, so drop the trigger first
        project.run_sql(
            f'drop trigger if exists "__dbt_mv_probe" on {s}.__dbt_mv_probe'
        )
        project.run_sql(f"drop table if exists {s}.__dbt_mv_probe")
        project.run_sql(f"drop table if exists {s}.__dbt_mv_probe_log")
    return True, None


@pytest.fixture(scope="class")
def requires_triggers(project):
    supported, reason = triggers_supported(project)
    if not supported:
        pytest.skip(f"MotherDuck doesn't support triggers yet: {reason}")


def trigger_ops(strategy):
    return ["merge"] if strategy == "merge" else ["1_delete", "2_insert"]


def triggers_per_upstream(strategy):
    return 3 * len(trigger_ops(strategy))


def expected_trigger_names(schema, mv_name, strategy):
    return sorted(
        f"dbt_mv:{schema}:{mv_name}:{event}:{op}"
        for event in ("insert", "update", "delete")
        for op in trigger_ops(strategy)
    )


sources_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    tables:
      - name: orders
      - name: regions
"""

customers_sql = """
{{ config(materialized='table') }}
select * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""

customers_renamed_sql = """
{{ config(materialized='table') }}
select * from (values (1, 'north'), (2, 'north'), (3, 'east')) as t(customer_id, region_code)
"""

customers_new_column_sql = """
{{ config(materialized='table') }}
select 1 as extra, *
from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""

customers_retyped_sql = """
{{ config(materialized='table') }}
select customer_id::bigint as customer_id, region_code
from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""

order_totals_full_sql = """
{{ config(materialized='materialized_view') }}
select c.region_code, sum(o.amount) as total, count(*) as n
from {{ source('raw', 'orders') }} o
join {{ ref('customers') }} c using (customer_id)
group by all
"""

order_totals_keyed_sql = """
{{ config(materialized='materialized_view') }}
select o.customer_id, any_value(r.region_name) as region_name, sum(o.amount) as total,
    count(*) as n
from {{ source('raw', 'orders') }} o
join {{ ref('customers') }} c using (customer_id)
join {{ source('raw', 'regions') }} r using (region_code)
group by all
"""

ORDER_TOTALS_FULL_QUERY = """
select c.region_code, sum(o.amount) as total, count(*) as n
from {schema}.orders o join {schema}.customers c using (customer_id)
group by all
"""

ORDER_TOTALS_KEYED_QUERY = """
select o.customer_id, any_value(r.region_name) as region_name, sum(o.amount) as total,
    count(*) as n
from {schema}.orders o
join {schema}.customers c using (customer_id)
join {schema}.regions r using (region_code)
group by all
"""

ORDER_TOTALS_BY_CUSTOMER_SQL = """
{{ config(materialized='materialized_view') }}
select o.customer_id, sum(o.amount) as total, count(*) as n
from {{ source('raw', 'orders') }} o
group by all
"""

ORDER_TOTALS_BY_CUSTOMER_QUERY = """
select o.customer_id, sum(o.amount) as total, count(*) as n
from {schema}.orders o group by all
"""


def create_sources(project):
    s = project.test_schema
    project.run_sql(
        f"create table {s}.orders (order_id int, customer_id int, amount int)"
    )
    project.run_sql(
        f"insert into {s}.orders values (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 3, 7)"
    )
    project.run_sql(
        f"create table {s}.regions (region_code varchar, region_name varchar)"
    )
    project.run_sql(
        f"insert into {s}.regions values ('north', 'North'), ('south', 'South'), ('east', 'East')"
    )


def rows(project, sql):
    return sorted(project.run_sql(sql, fetch="all"), key=repr)


def assert_mv_current(project, mv_name, query):
    s = project.test_schema
    assert rows(project, f"select * from {s}.{mv_name}") == rows(
        project, query.format(schema=s)
    )


def mv_triggers(project, mv_name, schema=None):
    """(table_name, trigger_name) of the triggers that maintain one view, on any table, with
    the version field (the last part of the name) left off."""
    schema = schema or project.test_schema
    return [
        (table, ":".join(name.split(":")[:5]))
        for table, name in rows(
            project,
            f"""
            select table_name, trigger_name from duckdb_triggers()
            where starts_with(trigger_name, 'dbt_mv:{schema}:{mv_name}:')
            """,
        )
    ]


def mv_versions(project, mv_name):
    """The version fields of a view's triggers: '<definition hash>-<settings hash>'."""
    return {
        name.split(":")[5]
        for (name,) in rows(
            project,
            "select trigger_name from duckdb_triggers() "
            f"where starts_with(trigger_name, 'dbt_mv:{project.test_schema}:{mv_name}:')",
        )
    }


def assert_triggers_are(project, mv_name, upstream_count, strategy):
    schema = project.test_schema
    triggers = mv_triggers(project, mv_name)
    assert len(triggers) == upstream_count * triggers_per_upstream(strategy)
    assert sorted({n for _, n in triggers}) == expected_trigger_names(
        schema, mv_name, strategy
    )


def mv_config(sql, **meta):
    """Replace a model's config() call, with the materialization's settings under meta."""
    _, _, rest = sql.partition("}}")
    return (
        "\n{{ config(materialized='materialized_view', meta="
        + repr(meta)
        + ") }}"
        + rest
    )


def combination_config(refresh, strategy):
    config = {"refresh": refresh, "refresh_strategy": strategy}
    if refresh == "keyed":
        config["refresh_key"] = "customer_id"
    return config


def exercise_dml(project, mv_name, query):
    """Insert, update, delete and truncate the source and check the MV after each write."""
    s = project.test_schema
    assert_mv_current(project, mv_name, query)
    project.run_sql(f"insert into {s}.orders values (5, 2, 100), (6, 3, 1)")
    assert_mv_current(project, mv_name, query)
    project.run_sql(f"update {s}.orders set amount = amount * 2 where customer_id = 1")
    assert_mv_current(project, mv_name, query)
    project.run_sql(f"update {s}.orders set customer_id = 2 where order_id = 4")
    assert_mv_current(project, mv_name, query)
    project.run_sql(f"delete from {s}.orders where customer_id = 2")
    assert_mv_current(project, mv_name, query)
    project.run_sql(f"truncate {s}.orders")
    assert rows(project, f"select * from {s}.{mv_name}") == []
    project.run_sql(f"insert into {s}.orders values (7, 1, 3), (8, 2, 4)")
    assert_mv_current(project, mv_name, query)


class TestMaterializedViewTriggersRejected:
    """Where MotherDuck rejects triggers (DuckLake), the build fails at CREATE TRIGGER and leaves
    nothing behind, since the table and its triggers are created in one transaction."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"sources.yml": sources_yml, "totals.sql": ORDER_TOTALS_BY_CUSTOMER_SQL}

    def test_build_fails_cleanly(self, project):
        supported, _ = triggers_supported(project)
        if supported:
            pytest.skip("MotherDuck supports triggers now; the other classes cover it")
        create_sources(project)
        results = run_dbt(["run"], expect_pass=False)
        assert results[0].status == "error"
        # Ask the database, not dbt's relation cache, which keeps the rolled-back rename
        tables = project.run_sql(
            "select table_name from information_schema.tables "
            f"where table_schema = '{project.test_schema}' and table_name like '%totals%'",
            fetch="all",
        )
        assert tables == []


@pytest.mark.usefixtures("requires_triggers")
class BaseMaterializedView:
    mv_sql = order_totals_full_sql

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": customers_sql,
            "order_totals.sql": self.mv_sql,
        }

    @pytest.fixture(scope="class", autouse=True)
    def built(self, project, requires_triggers):
        create_sources(project)
        run_dbt(["run"])


class TestMaterializedViewFullRefresh(BaseMaterializedView):
    def test_dml_keeps_mv_current(self, project):
        s = project.test_schema
        assert_triggers_are(project, "order_totals", 2, default_strategy(project))
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        project.run_sql(
            f"update {s}.customers set region_code = 'west' where customer_id = 1"
        )
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # A write that fails rolls the view back with it
        with pytest.raises(Exception, match="not a number"):
            project.run_sql(f"insert into {s}.orders values (9, 1, 'not a number')")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


class TestMaterializedViewRebuild(BaseMaterializedView):
    def test_rebuild_mv(self, project):
        before = mv_triggers(project, "order_totals")
        run_dbt(["run", "-s", "order_totals"])
        assert mv_triggers(project, "order_totals") == before
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # Switching the model to a table drops the triggers that maintained it
        write_file(
            order_totals_full_sql.replace("materialized_view", "table"),
            project.project_root,
            "models",
            "order_totals.sql",
        )
        run_dbt(["run", "-s", "order_totals"])
        assert mv_triggers(project, "order_totals") == []


class TestMaterializedViewUpstreamTableRebuild(BaseMaterializedView):
    def test_rebuild_upstream_table(self, project):
        s = project.test_schema
        strategy = default_strategy(project)
        # Same columns: dbt reloads customers in place and the triggers refresh the view
        write_file(
            customers_renamed_sql, project.project_root, "models", "customers.sql"
        )
        run_dbt(["run", "-s", "customers"])
        assert rows(
            project, f"select region_code from {s}.customers where customer_id = 2"
        ) == [("north",)]
        assert_triggers_are(project, "order_totals", 2, strategy)
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # A new column (in another position): dbt adds it and still reloads in place
        write_file(
            customers_new_column_sql, project.project_root, "models", "customers.sql"
        )
        run_dbt(["run", "-s", "customers"])
        assert rows(project, f"select extra from {s}.customers limit 1") == [(1,)]
        assert_triggers_are(project, "order_totals", 2, strategy)
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # --full-refresh of a table is the same rebuild
        run_dbt(["run", "-s", "customers", "--full-refresh"])
        assert_triggers_are(project, "order_totals", 2, strategy)

        # A retyped column: dbt swaps the table, detaches the view and warns
        write_file(
            customers_retyped_sql, project.project_root, "models", "customers.sql"
        )
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "can no longer be refreshed by trigger" in log
        assert "column(s) customer_id, extra of" in log
        assert mv_triggers(project, "order_totals") == []

        # Rebuilding the view re-attaches it
        run_dbt(["run", "-s", "order_totals"])
        assert_triggers_are(project, "order_totals", 2, strategy)
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


class TestMaterializedViewKeyNotUnique(BaseMaterializedView):
    mv_sql = mv_config(order_totals_full_sql, refresh="keyed", refresh_key="n")

    @pytest.fixture(scope="class", autouse=True)
    def built(self, project, requires_triggers):
        create_sources(project)
        type(self).results = run_dbt(["run"], expect_pass=False)

    def test_non_unique_key_errors(self, project):
        failed = [r for r in self.results if r.status == "error"]
        assert len(failed) == 1
        assert "is not unique" in failed[0].message


def _make_combination_test(refresh, strategy):
    class _Test(BaseMaterializedView):
        mv_sql = mv_config(
            order_totals_keyed_sql, **combination_config(refresh, strategy)
        )

        def test_combination_stays_exact(self, project):
            s = project.test_schema
            assert_triggers_are(project, "order_totals", 3, strategy)
            for _, sql in rows(
                project,
                "select trigger_name, sql from duckdb_triggers() "
                f"where starts_with(trigger_name, 'dbt_mv:{s}:order_totals:') "
                "and table_name = 'orders'",
            ):
                assert ("__dbt_keys" in sql) == (refresh == "keyed")
                assert ("MERGE INTO" in sql) == (strategy == "merge")

            exercise_dml(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
            project.run_sql(
                f"update {s}.regions set region_name = 'Norte' where region_code = 'north'"
            )
            assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
            project.run_sql(
                f"update {s}.customers set customer_id = 4 where customer_id = 2"
            )
            assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
            project.run_sql(f"delete from {s}.customers where customer_id = 1")
            assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)

    name = strategy.replace("+", "_").title().replace("_", "")
    _Test.__name__ = _Test.__qualname__ = f"TestMaterializedView{refresh.title()}{name}"
    return _Test


for _refresh in ("full", "keyed"):
    for _strategy in STRATEGIES:
        _cls = _make_combination_test(_refresh, _strategy)
        globals()[_cls.__name__] = _cls
del _cls, _refresh, _strategy


# ---------------------------------------------------------------------------------------
# Keyed refresh: NULL keys and composite keys
# ---------------------------------------------------------------------------------------


@pytest.mark.usefixtures("requires_triggers")
class BaseKeyedNullKey:
    """A keyed view whose key column gets NULLs. The triggers match keys with
    `is not distinct from`; with `=` a NULL key would never match its old row."""

    strategy = "delete+insert"

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "totals.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL,
                refresh="keyed",
                refresh_key="customer_id",
                refresh_strategy=cls.strategy,
            ),
        }

    @pytest.fixture(scope="class", autouse=True)
    @classmethod
    def built(cls, project, requires_triggers):
        create_sources(project)
        run_dbt(["run"])

    def null_rows(self, project):
        return rows(
            project,
            f"select total, n from {project.test_schema}.totals where customer_id is null",
        )

    def test_null_keys(self, project):
        s = project.test_schema
        assert_triggers_are(project, "totals", 1, self.strategy)
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)

        # A new NULL key, then more rows for the existing NULL key
        project.run_sql(f"insert into {s}.orders values (10, null, 4), (11, null, 6)")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(10, 2)]
        project.run_sql(f"insert into {s}.orders values (12, null, 1)")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(11, 3)]

        # A row's key moves to NULL and back
        project.run_sql(f"update {s}.orders set customer_id = null where order_id = 1")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(21, 4)]
        project.run_sql(f"update {s}.orders set customer_id = 1 where order_id = 1")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(11, 3)]

        # A value-only update of NULL-key rows
        project.run_sql(
            f"update {s}.orders set amount = amount + 1 where customer_id is null"
        )
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(14, 3)]

        # Every NULL-key row deleted: the NULL group goes away
        project.run_sql(f"delete from {s}.orders where customer_id is null")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == []


class TestMaterializedViewKeyedNullKeyDeleteInsert(BaseKeyedNullKey):
    strategy = "delete+insert"


class TestMaterializedViewKeyedNullKeyMerge(BaseKeyedNullKey):
    strategy = "merge"


composite_sources_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    tables:
      - name: sales
"""

SALES_BY_CUSTOMER_CHANNEL_SQL = """
{{ config(materialized='materialized_view') }}
select customer_id, channel, sum(amount) as total, count(*) as n
from {{ source('raw', 'sales') }}
group by all
"""

SALES_BY_CUSTOMER_CHANNEL_QUERY = """
select customer_id, channel, sum(amount) as total, count(*) as n
from {schema}.sales group by all
"""


@pytest.mark.usefixtures("requires_triggers")
class BaseKeyedCompositeKey:
    """A keyed view with a two-column refresh_key."""

    strategy = "delete+insert"

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": composite_sources_yml,
            "sales_totals.sql": mv_config(
                SALES_BY_CUSTOMER_CHANNEL_SQL,
                refresh="keyed",
                refresh_key=["customer_id", "channel"],
                refresh_strategy=cls.strategy,
            ),
        }

    @pytest.fixture(scope="class", autouse=True)
    @classmethod
    def built(cls, project, requires_triggers):
        s = project.test_schema
        project.run_sql(
            f"create table {s}.sales (sale_id int, customer_id int, channel varchar, amount int)"
        )
        project.run_sql(
            f"insert into {s}.sales values "
            "(1, 1, 'web', 10), (2, 1, 'web', 20), (3, 1, 'store', 5), "
            "(4, 2, 'web', 7), (5, 2, 'store', 3)"
        )
        run_dbt(["run"])

    def total_for(self, project, customer_id, channel):
        return rows(
            project,
            f"select total, n from {project.test_schema}.sales_totals "
            f"where customer_id = {customer_id} and channel = '{channel}'",
        )

    def test_composite_key(self, project):
        s = project.test_schema
        query = SALES_BY_CUSTOMER_CHANNEL_QUERY
        assert_triggers_are(project, "sales_totals", 1, self.strategy)
        for _, sql in rows(
            project,
            f"select trigger_name, sql from duckdb_triggers() "
            f"where starts_with(trigger_name, 'dbt_mv:{s}:sales_totals:')",
        ):
            assert "__dbt_keys" in sql
        assert_mv_current(project, "sales_totals", query)

        # New rows: one for an existing pair, two in one statement for a new pair
        project.run_sql(
            f"insert into {s}.sales values (6, 1, 'web', 1), (7, 3, 'web', 2), (8, 3, 'web', 5)"
        )
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 3, "web") == [(7, 2)]

        # Only the channel changes: (1, web) -> (1, store), customer_id stays
        project.run_sql(f"update {s}.sales set channel = 'store' where sale_id = 2")
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 1, "web") == [(11, 2)]
        assert self.total_for(project, 1, "store") == [(25, 2)]

        # Only the customer changes: (2, store) -> (1, store), channel stays
        project.run_sql(f"update {s}.sales set customer_id = 1 where sale_id = 5")
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 2, "store") == []
        assert self.total_for(project, 1, "store") == [(28, 3)]

        # Delete a whole key pair; rows sharing one of its columns stay
        project.run_sql(
            f"delete from {s}.sales where customer_id = 1 and channel = 'web'"
        )
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 1, "web") == []
        assert self.total_for(project, 1, "store") == [(28, 3)]
        assert self.total_for(project, 2, "web") == [(7, 1)]


class TestMaterializedViewKeyedCompositeKeyDeleteInsert(BaseKeyedCompositeKey):
    strategy = "delete+insert"


class TestMaterializedViewKeyedCompositeKeyMerge(BaseKeyedCompositeKey):
    strategy = "merge"


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewSwitchStrategy:
    """Rebuild one view through every refresh x refresh_strategy setting while a second
    view shares its upstream; each rebuild must leave exactly the new triggers."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "switching.sql": mv_config(ORDER_TOTALS_BY_CUSTOMER_SQL),
            "neighbour.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL, refresh_strategy="delete+insert"
            ),
        }

    def test_switching(self, project):
        create_sources(project)
        run_dbt(["run"])
        neighbour_before = mv_triggers(project, "neighbour")
        assert_triggers_are(project, "neighbour", 1, "delete+insert")

        sequence = [
            ("full", "merge"),
            ("full", "delete+insert"),
            ("keyed", "merge"),
            ("keyed", "delete+insert"),
            ("full", "merge"),
            ("keyed", "delete+insert"),
        ]
        s = project.test_schema
        for i, (refresh, strategy) in enumerate(sequence):
            write_file(
                mv_config(
                    ORDER_TOTALS_BY_CUSTOMER_SQL,
                    **combination_config(refresh, strategy),
                ),
                project.project_root,
                "models",
                "switching.sql",
            )
            run_dbt(["run", "-s", "switching"])
            assert_triggers_are(project, "switching", 1, strategy)
            assert mv_triggers(project, "neighbour") == neighbour_before

            project.run_sql(
                f"insert into {s}.orders values ({100 + i}, {i % 3 + 1}, {i})"
            )
            project.run_sql(
                f"update {s}.orders set customer_id = 9 where order_id = {100 + i}"
            )
            project.run_sql(f"delete from {s}.orders where order_id = 1")
            for mv in ("switching", "neighbour"):
                assert_mv_current(project, mv, ORDER_TOTALS_BY_CUSTOMER_QUERY)


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewSharedUpstreamMerge:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "totals_a.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL, refresh_strategy="merge"
            ),
            "totals_b.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL, refresh_strategy="merge"
            ),
        }

    def test_two_merge_views(self, project):
        create_sources(project)
        run_dbt(["run", "-s", "totals_a"])
        results = run_dbt(["run", "-s", "totals_b"], expect_pass=False)
        # The second merge view is refused instead of breaking the upstream on DuckDB 2.0.x
        assert "refresh_strategy='merge' can't share upstream" in results[0].message
        assert mv_triggers(project, "totals_b") == []
        exercise_dml(project, "totals_a", ORDER_TOTALS_BY_CUSTOMER_QUERY)


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewIncrementalMergeUpstream:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "events.sql": """
{{ config(materialized='incremental', unique_key='id',
          incremental_strategy=var('strategy', 'merge')) }}
select * from (values (1, 10), (2, 20)) as t(id, v)
{% if is_incremental() %} where id > 100 {% endif %}
""",
            "event_totals.sql": """
{{ config(materialized='materialized_view') }}
select sum(v) as total from {{ ref('events') }}
""",
        }

    def test_merge_strategy_errors_clearly(self, project):
        run_dbt(["run"])
        results = run_dbt(["run", "-s", "events"], expect_pass=False)
        assert "MERGE INTO a table with triggers" in results[0].message
        assert "event_totals" in results[0].message

        # delete+insert works, and the full-refresh path reloads in place
        run_dbt(["run", "-s", "events", "--vars", "strategy: delete+insert"])
        run_dbt(
            [
                "run",
                "-s",
                "events",
                "--full-refresh",
                "--vars",
                "strategy: delete+insert",
            ]
        )
        s = project.test_schema
        project.run_sql(f"insert into {s}.events values (3, 5)")
        assert rows(project, f"select total from {s}.event_totals") == [(35,)]


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewUpstreamErrors:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "base.sql": "{{ config(materialized='table') }} select 1 as id",
            "base_view.sql": "{{ config(materialized='view') }} select 1 as id",
            "mv1.sql": "{{ config(materialized='materialized_view') }} "
            "select * from {{ ref('base') }}",
            "mv_chain.sql": "{{ config(materialized='materialized_view') }} "
            "select * from {{ ref('mv1') }}",
            "mv_on_view.sql": "{{ config(materialized='materialized_view') }} "
            "select * from {{ ref('base_view') }}",
        }

    def test_unsupported_upstreams_error(self, project):
        results = run_dbt(["run"], expect_pass=False)
        messages = {r.node.name: r.message for r in results if r.status == "error"}
        assert set(messages) == {"mv_chain", "mv_on_view"}
        assert "Chaining isn't supported" in messages["mv_chain"]
        assert "which is a view" in messages["mv_on_view"]


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewConcurrentMergeViews:
    """Four merge views on one upstream, built by one run with 4 threads. The builds
    can't see each other's uncommitted triggers, so they coordinate through the
    adapter (or see the winner's committed triggers): exactly one keeps the upstream
    and the others fail before building anything."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            **{
                f"merge_{i}.sql": mv_config(
                    ORDER_TOTALS_BY_CUSTOMER_SQL, refresh_strategy="merge"
                )
                for i in range(4)
            },
        }

    def test_concurrent_merge_views(self, project):
        create_sources(project)
        results = run_dbt(["run", "--threads", "4"], expect_pass=False)
        attached = [
            f"merge_{i}" for i in range(4) if mv_triggers(project, f"merge_{i}")
        ]
        assert len(attached) == 1
        failed = [r for r in results if r.status == "error"]
        assert len(failed) == 3
        for r in failed:
            # A build that starts after the winner commits finds its triggers instead of
            # its claim, so "built by this dbt run" isn't always in the message
            assert "can't share upstream" in r.message
            assert attached[0] in r.message
        # What decides whether a finished merge view keeps its claim
        s = project.test_schema
        with project.adapter.connection_named("claim_check"):
            assert project.adapter._mv_merge_triggers_committed(
                project.database, f"dbt_mv:{s}:{attached[0]}:"
            )
            loser = next(f"merge_{i}" for i in range(4) if f"merge_{i}" != attached[0])
            assert not project.adapter._mv_merge_triggers_committed(
                project.database, f"dbt_mv:{s}:{loser}:"
            )
        s = project.test_schema
        project.run_sql(f"insert into {s}.orders values (99, 1, 1)")
        project.run_sql(f"delete from {s}.orders where order_id = 2")
        for mv in attached:
            assert_mv_current(project, mv, ORDER_TOTALS_BY_CUSTOMER_QUERY)


seed_view_sql = """
{{ config(materialized='materialized_view') }}
select sum(price) as total from {{ ref('prices') }}
"""


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewSeedUpstream:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {"prices.csv": "item,price\na,1\nb,2\n"}

    @pytest.fixture(scope="class")
    def models(self):
        return {"price_total.sql": seed_view_sql}

    def total(self, project):
        return rows(project, f"select total from {project.test_schema}.price_total")

    def test_seed_rebuilds_keep_the_view_current(self, project):
        strategy = default_strategy(project)
        run_dbt(["seed"])
        run_dbt(["run"])
        assert self.total(project) == [(3,)]

        # A re-seed truncates and reloads the table, which fires the triggers
        write_file(
            "item,price\na,1\nb,2\nc,10\n", project.project_root, "seeds", "prices.csv"
        )
        run_dbt(["seed"])
        assert self.total(project) == [(13,)]

        # --full-refresh reloads the table in place too, instead of dropping it
        write_file("item,price\na,5\n", project.project_root, "seeds", "prices.csv")
        run_dbt(["seed", "--full-refresh"])
        assert_triggers_are(project, "price_total", 1, strategy)
        assert self.total(project) == [(5,)]

        # ...also when the seed gains a column
        write_file(
            "item,qty,price\na,1,5\nb,2,6\n",
            project.project_root,
            "seeds",
            "prices.csv",
        )
        run_dbt(["seed", "--full-refresh"])
        assert_triggers_are(project, "price_total", 1, strategy)
        assert self.total(project) == [(11,)]

        # A retyped column detaches the view with a warning instead of silently
        write_file(
            "item,qty,price\na,1,5.5\n", project.project_root, "seeds", "prices.csv"
        )
        _, log = run_dbt_and_capture(["seed", "--full-refresh"])
        assert "can no longer be refreshed by trigger" in log
        assert "column(s) price of" in log
        assert mv_triggers(project, "price_total") == []

        # Rebuilding the view re-attaches it
        run_dbt(["run"])
        assert_triggers_are(project, "price_total", 1, strategy)
        assert self.total(project) == [(5.5,)]


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewIncrementalFullRefreshNewColumn:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "events.sql": """
{{ config(materialized='incremental', unique_key='id', incremental_strategy='delete+insert') }}
select * {% if var('extra', false) %}, 'x' as note{% endif %}
from (values (1, 10), (2, 20)) as t(id, v)
""",
            "event_totals.sql": """
{{ config(materialized='materialized_view') }}
select sum(v) as total from {{ ref('events') }}
""",
        }

    def test_full_refresh_with_new_column_keeps_triggers(self, project):
        run_dbt(["run"])
        run_dbt(["run", "-s", "events", "--full-refresh", "--vars", "extra: true"])
        s = project.test_schema
        assert_triggers_are(project, "event_totals", 1, default_strategy(project))
        assert rows(project, f"select note from {s}.events limit 1") == [("x",)]
        project.run_sql(f"insert into {s}.events values (3, 5, 'y')")
        assert rows(project, f"select total from {s}.event_totals") == [(35,)]


# ---------------------------------------------------------------------------------------
# dbt's materialized view flow: refresh, alter, rebuild, on_configuration_change
# ---------------------------------------------------------------------------------------


def order_totals_with(meta=None, **config):
    """order_totals_full_sql with settings under meta and other config at the root."""
    args = "".join(f", {k}={v!r}" for k, v in config.items())
    if meta:
        args += f", meta={meta!r}"
    return order_totals_full_sql.replace(
        "config(materialized='materialized_view')",
        f"config(materialized='materialized_view'{args})",
    )


def add_marker(project, extra_columns=0):
    """A row no trigger would write: it survives until the view's table is rebuilt (no
    upstream writes happen in between)."""
    values = ", ".join(["'marker'"] + ["-1"] * (2 + extra_columns))
    project.run_sql(f"insert into {project.test_schema}.order_totals values ({values})")


def has_marker(project):
    return rows(
        project,
        f"select count(*) from {project.test_schema}.order_totals "
        "where region_code = 'marker'",
    ) == [(1,)]


def catalog_type(project, name):
    catalog = run_dbt(["docs", "generate"])
    return catalog.nodes[f"model.test.{name}"].metadata.type


def write_model(project, name, sql):
    write_file(sql, project.project_root, "models", f"{name}.sql")


class TestMaterializedViewLifecycle(BaseMaterializedView):
    def test_lifecycle(self, project):
        s = project.test_schema
        default = default_strategy(project)
        other = "delete+insert" if default == "merge" else "merge"
        assert catalog_type(project, "order_totals") == "MATERIALIZED VIEW"
        assert catalog_type(project, "customers") == "BASE TABLE"
        (version,) = mv_versions(project, "order_totals")
        definition, settings = version.split("-")

        # Nothing changed: refresh runs nothing, the table and triggers stay
        add_marker(project)
        run_dbt(["run", "-s", "order_totals"])
        assert has_marker(project)
        assert mv_versions(project, "order_totals") == {version}

        # Only the refresh settings changed: alter swaps the triggers, the table stays
        write_model(
            project, "order_totals", order_totals_with({"refresh_strategy": other})
        )
        run_dbt(["run", "-s", "order_totals"])
        assert has_marker(project)
        assert_triggers_are(project, "order_totals", 2, other)
        (altered,) = mv_versions(project, "order_totals")
        assert altered.split("-")[0] == definition
        assert altered.split("-")[1] != settings
        project.run_sql(f"delete from {s}.order_totals where region_code = 'marker'")
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # on_configuration_change='continue' leaves the view as it is, with a warning
        add_marker(project)
        write_model(
            project,
            "order_totals",
            order_totals_with(
                {"refresh_strategy": default}, on_configuration_change="continue"
            ),
        )
        _, out = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "on_configuration_change` was set to `continue`" in out
        assert has_marker(project)
        assert mv_versions(project, "order_totals") == {altered}

        # ... and 'fail' fails the model
        write_model(
            project,
            "order_totals",
            order_totals_with(
                {"refresh_strategy": default}, on_configuration_change="fail"
            ),
        )
        run_dbt(["run", "-s", "order_totals"], expect_pass=False)
        assert has_marker(project)
        assert mv_versions(project, "order_totals") == {altered}

        # A new model SQL rebuilds the table
        biggest = "count(*) as n, max(o.amount) as biggest"
        write_model(
            project,
            "order_totals",
            order_totals_with().replace("count(*) as n", biggest),
        )
        run_dbt(["run", "-s", "order_totals"])
        assert not has_marker(project)
        (rebuilt,) = mv_versions(project, "order_totals")
        assert rebuilt.split("-")[0] != definition
        assert_mv_current(
            project,
            "order_totals",
            ORDER_TOTALS_FULL_QUERY.replace("count(*) as n", biggest),
        )

        # --full-refresh rebuilds it even when nothing changed
        add_marker(project, extra_columns=1)
        run_dbt(["run", "-s", "order_totals", "--full-refresh"])
        assert not has_marker(project)
        assert mv_versions(project, "order_totals") == {rebuilt}


select_star_sql = """
{{ config(materialized='materialized_view') }}
select * from {{ ref('customers') }}
"""


class TestMaterializedViewUpstreamColumnsChange:
    """The model SQL is unchanged, but `select *` now returns a new upstream column: dbt
    sees the columns changed and rebuilds the view."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"customers.sql": customers_sql, "everyone.sql": select_star_sql}

    def test_new_upstream_column_rebuilds(self, project, requires_triggers):
        s = project.test_schema
        run_dbt(["run"])
        write_model(project, "customers", customers_new_column_sql)
        run_dbt(["run"])
        columns = rows(project, f"select column_name from (describe {s}.everyone)")
        assert sorted(c for (c,) in columns) == ["customer_id", "extra", "region_code"]
        assert_mv_current(project, "everyone", "select * from {schema}.customers")
        project.run_sql(
            f"insert into {s}.customers by name "
            "select 4 as customer_id, 'west' as region_code, 1 as extra"
        )
        assert_mv_current(project, "everyone", "select * from {schema}.customers")


class TestMaterializedViewSwitchAway(BaseMaterializedView):
    """Switching to another materialization drops the view's triggers, so upstream writes
    keep working and nothing writes into the new relation."""

    def test_switch_to_view_incremental_table(self, project):
        s = project.test_schema
        sequence = (
            "view",
            "materialized_view",
            "incremental",
            "materialized_view",
            "table",
        )
        for materialized in sequence:
            write_model(
                project,
                "order_totals",
                order_totals_full_sql.replace("materialized_view", materialized),
            )
            run_dbt(["run", "-s", "order_totals"])
            is_mv = materialized == "materialized_view"
            assert bool(mv_triggers(project, "order_totals")) == is_mv
            expected_type = {"materialized_view": "MATERIALIZED VIEW", "view": "VIEW"}
            assert catalog_type(project, "order_totals") == expected_type.get(
                materialized, "BASE TABLE"
            )
            project.run_sql(f"insert into {s}.orders values (50, 1, 1)")
            project.run_sql(f"delete from {s}.orders where order_id = 50")
            if materialized != "incremental":
                assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


watched_customers_as_mv_sql = """
{{ config(materialized='materialized_view') }}
select row_number() over () as customer_id, region_code from {{ source('raw', 'regions') }}
"""


class TestMaterializedViewWatchedTableCantBecomeOne(BaseMaterializedView):
    """A table that a materialized view reads can't become a materialized_view: that would
    chain them, and DuckDB won't rename a table with triggers anyway."""

    def test_switching_a_watched_table_fails_clearly(self, project):
        s = project.test_schema
        write_model(project, "customers", watched_customers_as_mv_sql)
        _, out = run_dbt_and_capture(["run", "-s", "customers"], expect_pass=False)
        assert "a materialized_view can't feed another" in out
        assert "order_totals" in out
        # Nothing changed: customers is still a table and order_totals still updates
        assert catalog_type(project, "customers") == "BASE TABLE"
        project.run_sql(f"insert into {s}.orders values (50, 1, 1)")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


# ---------------------------------------------------------------------------------------
# Projects without materialized views
# ---------------------------------------------------------------------------------------

plain_incremental_sql = """
{{ config(materialized='incremental', unique_key='customer_id') }}
select * from {{ ref('customers') }}
"""


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewLookupsSkippedWithoutViews:
    """With no dbt_mv triggers, each run checks duckdb_triggers() once and the table,
    incremental, seed and catalog paths skip their per-relation lookups."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"customers.sql": customers_sql, "inc.sql": plain_incremental_sql}

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"seed_rows.csv": "id,name\n1,a\n2,b\n"}

    def test_one_lookup_per_run(self, project):
        # duckdb_triggers() sees every attached database, so another run's views count
        others = project.run_sql(
            "select count(*) from duckdb_triggers() "
            "where starts_with(trigger_name, 'dbt_mv')",
            fetch="one",
        )[0]
        if others:
            pytest.skip("another database has materialized_view triggers")
        for args in (
            ["seed"],
            ["run"],
            ["run"],
            ["seed", "--full-refresh"],
            ["run", "--full-refresh"],
            ["docs", "generate"],
        ):
            _, log = run_dbt_and_capture(["--debug", *args])
            assert log.count("duckdb_triggers()") == 1, args


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewMissingTriggersRebuild(BaseMaterializedView):
    """Writes made while a trigger was missing never reached the view, so a view with an
    incomplete set of triggers is rebuilt, not just re-attached."""

    def test_missing_triggers_rebuild(self, project):
        s = project.test_schema
        for table, name in rows(
            project,
            "select table_name, trigger_name from duckdb_triggers() "
            f"where starts_with(trigger_name, 'dbt_mv:{s}:order_totals:insert:') "
            "and table_name = 'orders'",
        ):
            project.run_sql(f'drop trigger "{name}" on {s}.{table}')
        project.run_sql(f"insert into {s}.orders values (9, 1, 1000)")
        with pytest.raises(AssertionError):
            assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "some of its triggers are missing" in log
        assert_triggers_are(project, "order_totals", 2, default_strategy(project))
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


def mv_index_count(project, name):
    return rows(
        project,
        "select count(*) from duckdb_indexes() "
        f"where schema_name = '{project.test_schema}' and table_name = '{name}'",
    )[0][0]


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewIndexChange(BaseMaterializedView):
    """Adding, changing or removing indexes applies without rebuilding the table."""

    def test_index_changes_apply(self, project):
        assert mv_index_count(project, "order_totals") == 0
        add_marker(project)

        write_model(
            project,
            "order_totals",
            order_totals_with(indexes=[{"columns": ["region_code"]}]),
        )
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "its refresh settings or indexes changed" in log
        assert mv_index_count(project, "order_totals") == 1
        assert has_marker(project)

        write_model(
            project,
            "order_totals",
            order_totals_with(
                indexes=[{"columns": ["region_code", "total"], "unique": True}]
            ),
        )
        run_dbt(["run", "-s", "order_totals"])
        sql = rows(
            project,
            "select sql from duckdb_indexes() "
            f"where schema_name = '{project.test_schema}' and table_name = 'order_totals'",
        )[0][0]
        assert sql.lower().startswith("create unique index")
        assert has_marker(project)

        # Unchanged: no-op
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "indexes changed" not in log

        write_model(project, "order_totals", order_totals_full_sql)
        run_dbt(["run", "-s", "order_totals"])
        assert mv_index_count(project, "order_totals") == 0
        assert has_marker(project)
        project.run_sql(
            f"delete from {project.test_schema}.order_totals where region_code = 'marker'"
        )
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


fk_parent_schema_yml = """
version: 2
models:
  - name: parent
    config:
      contract: {enforced: true}
    columns:
      - {name: id, data_type: int, constraints: [{type: primary_key}]}
  - name: other_parent
    config:
      contract: {enforced: true}
    columns:
      - {name: id, data_type: int, constraints: [{type: primary_key}]}
  - name: child
    config:
      contract: {enforced: true}
    columns:
      - name: parent_id
        data_type: int
        constraints: [{type: foreign_key, to: ref('parent'), to_columns: [id]}]
      - {name: amount, data_type: int}
"""

fk_models = {
    "parent.sql": "{{ config(materialized='table') }} select 1 as id",
    "other_parent.sql": "{{ config(materialized='table') }} select 1 as id",
    "child.sql": """
-- depends_on: {{ ref('parent') }}
-- depends_on: {{ ref('other_parent') }}
{{ config(materialized='table') }}
select 1 as parent_id, 5 as amount
""",
    "schema.yml": fk_parent_schema_yml,
}


def child_references(project):
    return rows(
        project,
        "select referenced_table from duckdb_constraints() "
        f"where schema_name = '{project.test_schema}' and table_name = 'child' "
        "and constraint_type = 'FOREIGN KEY'",
    )


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewForeignKeyTargetChange:
    """Pointing a watched table's foreign key at another table is a constraint change."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            **fk_models,
            "child_total.sql": "{{ config(materialized='materialized_view') }} "
            "select sum(amount) as total from {{ ref('child') }}",
        }

    def test_target_change_detaches(self, project):
        run_dbt(["run"])
        assert child_references(project) == [("parent",)]

        write_file(
            fk_parent_schema_yml.replace(
                "to: ref('parent')", "to: ref('other_parent')"
            ),
            project.project_root,
            "models",
            "schema.yml",
        )
        _, log = run_dbt_and_capture(["run", "-s", "child"])
        assert "The constraints of" in log
        assert child_references(project) == [("other_parent",)]
        assert mv_triggers(project, "child_total") == []


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewForeignKeyParentUpstream:
    """A watched table that another table's foreign key references can't be reloaded with
    DELETE, so dbt detaches its views with a warning and takes the usual rebuild path."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            **fk_models,
            "parent_count.sql": "{{ config(materialized='materialized_view') }} "
            "select count(*) as n from {{ ref('parent') }}",
        }

    def test_parent_rebuild(self, project):
        run_dbt(["run"])
        assert len(mv_triggers(project, "parent_count")) == triggers_per_upstream(
            default_strategy(project)
        )
        # MotherDuck can't rebuild a table that a foreign key references, with or
        # without triggers, so the model fails, and its transaction restores the triggers
        _, log = run_dbt_and_capture(["run", "-s", "parent"], expect_pass=False)
        assert "is referenced by a foreign key from child" in log
        assert "depend on it" in log
        assert len(mv_triggers(project, "parent_count")) == triggers_per_upstream(
            default_strategy(project)
        )
        s = project.test_schema
        assert rows(project, f"select * from {s}.child") == [(1, 5)]
        project.run_sql(f"insert into {s}.parent values (2)")
        assert rows(project, f"select n from {s}.parent_count") == [(2,)]


# ---------------------------------------------------------------------------------------
# Ported from dbt-duckdb 6d7b242, 057934b, a2edc00 and a4b050e
# ---------------------------------------------------------------------------------------


def index_signatures(project, table):
    return rows(
        project,
        "select is_unique, expressions from duckdb_indexes() "
        f"where schema_name = '{project.test_schema}' and table_name = '{table}'",
    )


def schema_triggers_on(project, table_pattern):
    """The number of dbt_mv triggers on tables in the test schema matching a LIKE pattern."""
    return rows(
        project,
        "select count(*) from duckdb_triggers() "
        f"where schema_name = '{project.test_schema}' "
        f"and table_name like '{table_pattern}' and starts_with(trigger_name, 'dbt_mv')",
    )[0][0]


def copy_state(project):
    state = os.path.join(project.project_root, "prod_state")
    os.makedirs(state)
    shutil.copy(os.path.join(project.project_root, "target", "manifest.json"), state)
    return state


indexed_customers_sql = """
{{ config(materialized='table', indexes=[{'columns': ['customer_id'], 'unique': true}, {'columns': ['region_code']}]) }}
select * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""


class TestMaterializedViewReloadKeepsIndexes(BaseMaterializedView):
    """A reloaded upstream keeps its indexes: a UNIQUE index created again after the reload
    would fail at commit, and other indexes would pile up."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": indexed_customers_sql,
            "order_totals.sql": order_totals_full_sql,
        }

    def test_reload_with_indexes(self, project):
        s = project.test_schema
        expected = [(False, "[region_code]"), (True, "[customer_id]")]
        assert index_signatures(project, "customers") == expected
        for _ in range(2):
            _, log = run_dbt_and_capture(["run", "-s", "customers"])
            assert "Reloading" in log
            assert index_signatures(project, "customers") == expected
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream(
            default_strategy(project)
        )

        # Indexes the model no longer configures are dropped, new ones created
        write_model(
            project,
            "customers",
            indexed_customers_sql.replace(
                "{'columns': ['region_code']}",
                "{'columns': ['region_code', 'customer_id']}",
            ),
        )
        run_dbt(["run", "-s", "customers"])
        assert index_signatures(project, "customers") == [
            (False, "[region_code, customer_id]"),
            (True, "[customer_id]"),
        ]
        project.run_sql(f"insert into {s}.orders values (9, 3, 1)")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


hooked_customers_sql = """
{{ config(materialized='table',
          post_hook="create unique index if not exists by_hand on {{ this }} (customer_id)") }}
select * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""


class TestMaterializedViewReloadKeepsOtherIndexes(BaseMaterializedView):
    """A reload leaves indexes dbt didn't create alone, so a post-hook that creates a UNIQUE
    index if it doesn't exist keeps working."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": hooked_customers_sql,
            "order_totals.sql": order_totals_full_sql,
        }

    def test_hook_index_kept(self, project):
        for _ in range(2):
            _, log = run_dbt_and_capture(["run", "-s", "customers"])
            assert "Reloading" in log
        assert rows(
            project,
            "select index_name from duckdb_indexes() "
            f"where schema_name = '{project.test_schema}' and table_name = 'customers'",
        ) == [("by_hand",)]


dup_customers_sql = """
{{ config(materialized='table') }}
select * from (values (1, 'north'), (1, 'north'), (2, 'south')) as t(customer_id, region_code)
"""


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewNewUniqueIndexOnDuplicates:
    """Deduping an upstream and adding a unique index in the same change: the current rows
    violate the index, so the upstream is rebuilt rather than reloaded."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "customers.sql": dup_customers_sql,
            "region_count.sql": "{{ config(materialized='materialized_view') }} "
            "select count(*) as n from {{ ref('customers') }}",
        }

    def test_dedupe_with_unique_index(self, project):
        s = project.test_schema
        run_dbt(["run"])
        write_model(
            project,
            "customers",
            "{{ config(materialized='table', indexes=[{'columns': ['customer_id'], 'unique': true}]) }}\n"
            "select distinct * from (values (1, 'north'), (1, 'north'), (2, 'south')) "
            "as t(customer_id, region_code)",
        )
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "have duplicates for the new unique index" in log
        assert index_signatures(project, "customers") == [(True, "[customer_id]")]
        assert rows(project, f"select count(*) from {s}.customers") == [(2,)]


class TestMaterializedViewIndexOnNewColumn(BaseMaterializedView):
    """A reload that adds a column and an index on it creates the index after the column."""

    def test_index_on_new_column(self, project):
        write_model(
            project,
            "customers",
            customers_new_column_sql.replace(
                "materialized='table'",
                "materialized='table', indexes=[{'columns': ['extra'], 'unique': false}]",
            ),
        )
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "Reloading" in log
        assert index_signatures(project, "customers") == [(False, "[extra]")]
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream(
            default_strategy(project)
        )


documented_mv_yml = """
version: 2
models:
  - name: order_totals
    description: Totals by region
    config:
      persist_docs: {relation: true, columns: true}
    columns:
      - name: total
        description: Sum of amounts
"""


class TestMaterializedViewPersistDocs(BaseMaterializedView):
    """persist_docs comments on a materialized_view's table as a table."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": customers_sql,
            "order_totals.sql": order_totals_full_sql,
            "schema.yml": documented_mv_yml,
        }

    def test_comments(self, project):
        s = project.test_schema
        assert rows(
            project,
            "select comment from duckdb_tables() "
            f"where schema_name = '{s}' and table_name = 'order_totals'",
        ) == [("Totals by region",)]
        assert rows(
            project,
            f"select comment from duckdb_columns() where schema_name = '{s}' "
            "and table_name = 'order_totals' and column_name = 'total'",
        ) == [("Sum of amounts",)]


class TestMaterializedViewDropAfterCommit(BaseMaterializedView):
    """Dropping a materialized_view after the model's commit (switching it to a view drops
    the backup) really drops it: the trigger lookup doesn't open a transaction that the
    connection's release rolls back."""

    def test_switch_to_view_leaves_no_backup(self, project):
        s = project.test_schema
        write_model(
            project,
            "order_totals",
            order_totals_full_sql.replace("materialized_view", "view"),
        )
        run_dbt(["run", "-s", "order_totals"])
        assert (
            rows(
                project,
                f"select table_name from duckdb_tables() where schema_name = '{s}' "
                "and table_name like 'order_totals%'",
            )
            == []
        )
        assert mv_triggers(project, "order_totals") == []


class TestMaterializedViewUpstreamBecomesView(BaseMaterializedView):
    """A watched table can't be renamed or silently dropped, so switching it to a view
    detaches the views that read it."""

    def test_upstream_to_view(self, project):
        write_model(project, "customers", customers_sql.replace("'table'", "'view'"))
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "is replaced by another relation" in log
        assert "can no longer be refreshed by trigger" in log
        assert mv_triggers(project, "order_totals") == []
        assert catalog_type(project, "customers") == "VIEW"
        project.run_sql(f"insert into {project.test_schema}.orders values (9, 1, 1)")


class TestMaterializedViewSourceOverMaterializedView(BaseMaterializedView):
    """A source() pointing at another view's table is chaining too."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml.replace(
                "      - name: regions",
                "      - name: regions\n      - name: order_totals",
            ),
            "customers.sql": customers_sql,
            "order_totals.sql": order_totals_full_sql,
        }

    def test_rejected(self, project):
        write_model(
            project,
            "region_count",
            "{{ config(materialized='materialized_view') }} "
            "select count(*) as n from {{ source('raw', 'order_totals') }}",
        )
        _, log = run_dbt_and_capture(["run", "-s", "region_count"], expect_pass=False)
        assert "is a materialized_view. Chaining isn't supported" in log


class TestMaterializedViewSqlHeaderRejected(BaseMaterializedView):
    def test_sql_header(self, project):
        write_model(
            project,
            "order_totals",
            "{% call set_sql_header(config) %}set threads = 1;{% endcall %}"
            + order_totals_full_sql,
        )
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"], expect_pass=False)
        assert "sql_header isn't supported" in log


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewKeyedUpstreamWithKeyWarns:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "customers.sql": customers_sql,
            "schema.yml": """
version: 2
models:
  - name: customers
    config:
      contract: {enforced: true}
    columns:
      - {name: customer_id, data_type: int, constraints: [{type: primary_key}]}
      - {name: region_code, data_type: varchar}
""",
            "by_customer.sql": mv_config(
                "}} select customer_id, region_code from {{ ref('customers') }}",
                refresh="keyed",
                refresh_key="customer_id",
            ),
        }

    def test_warns(self, project):
        run_dbt(["run", "-s", "customers"])
        _, log = run_dbt_and_capture(["run", "-s", "by_customer"])
        assert "ON CONFLICT DO UPDATE" in log


nocase_regions_sql = """
{{ config(materialized='table') }}
select 1 as id, 'basic'::varchar collate nocase as name
"""


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewMergeCaseOnlyUpdate:
    """A merge refresh applies an update that only changes the case of a NOCASE value."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "regions.sql": nocase_regions_sql,
            "names.sql": mv_config(
                "}} select id, name from {{ ref('regions') }}",
                refresh="keyed",
                refresh_key="id",
                refresh_strategy="merge",
            ),
        }

    def test_case_change(self, project):
        s = project.test_schema
        run_dbt(["run"])
        project.run_sql(f"update {s}.regions set name = 'Basic'")
        assert rows(project, f"select name from {s}.names") == [("Basic",)]


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewUpstreamCollationChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "regions.sql": nocase_regions_sql,
            "names.sql": "{{ config(materialized='materialized_view') }} "
            "select id, name from {{ ref('regions') }}",
        }

    def test_collation_change_rebuilds(self, project):
        s = project.test_schema
        run_dbt(["run"])
        write_model(
            project, "regions", nocase_regions_sql.replace(" collate nocase", "")
        )
        _, log = run_dbt_and_capture(["run", "-s", "regions"])
        assert "changed type, collation, default or nullability" in log
        assert rows(
            project,
            f"select count(*) from {s}.regions where name = 'BASIC'",
        ) == [(0,)]


class TestMaterializedViewContractColumnOrder(BaseMaterializedView):
    """An enforced contract in another column order than the SELECT doesn't rebuild the
    view on every run."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": customers_sql,
            "order_totals.sql": order_totals_full_sql,
            "schema.yml": """
version: 2
models:
  - name: order_totals
    config:
      contract: {enforced: true}
    columns:
      - {name: n, data_type: bigint}
      - {name: total, data_type: hugeint}
      - {name: region_code, data_type: varchar}
""",
        }

    def test_no_rebuild(self, project):
        project.run_sql(
            f"insert into {project.test_schema}.order_totals by name "
            "select 'marker' as region_code, -1 as total, -1 as n"
        )
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "columns changed" not in log
        assert has_marker(project)


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewParallelUpstreamWriters:
    """Two upstream models of one view built in parallel don't conflict: they take the
    view's writer lock in turn."""

    @pytest.fixture(scope="class")
    def models(self):
        upstream = (
            "{{ config(materialized='table') }} select range as id from range(20000)"
        )
        return {
            "left_ids.sql": upstream,
            "right_ids.sql": upstream,
            "pairs.sql": "{{ config(materialized='materialized_view') }} "
            "select count(*) as n from {{ ref('left_ids') }} l "
            "join {{ ref('right_ids') }} r using (id)",
        }

    def test_parallel(self, project):
        run_dbt(["run"])
        for _ in range(3):
            run_dbt(["run", "-s", "left_ids", "right_ids", "--threads", "4"])
        assert rows(project, f"select n from {project.test_schema}.pairs") == [(20000,)]


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewsShareUpstreamInParallel:
    """Several views on one upstream, first built in parallel."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            **{
                f"totals_{i}.sql": "{{ config(materialized='materialized_view') }} "
                f"select sum(amount) + {i} as total from {{{{ source('raw', 'orders') }}}}"
                for i in range(4)
            },
        }

    def test_parallel_first_build(self, project):
        s = project.test_schema
        create_sources(project)
        run_dbt(["run", "--threads", "4"])
        project.run_sql(f"insert into {s}.orders values (9, 1, 100)")
        for i in range(4):
            assert rows(project, f"select total from {s}.totals_{i}") == [(142 + i,)]


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewReplacedBySeed:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "customers.sql": customers_sql,
            "thing.sql": "{{ config(materialized='materialized_view') }} "
            "select customer_id as id from {{ ref('customers') }}",
        }

    def test_seed_replaces_view(self, project):
        run_dbt(["run"])
        os.remove(os.path.join(project.project_root, "models", "thing.sql"))
        write_file("id\n7\n", project.project_root, "seeds", "thing.csv")
        run_dbt(["seed"])
        assert rows(project, f"select id from {project.test_schema}.thing") == [(7,)]
        assert mv_triggers(project, "thing") == []


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewDeferredUpstreamRejected:
    """With --defer / --favor-state the model SQL reads another environment's table; its
    triggers would outlive this environment there, so the build is refused."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "customers.sql": "{{ config(materialized='table', "
            "alias='customers_' ~ var('env', 'dev')) }} select 1 as customer_id",
            "customer_count.sql": "{{ config(materialized='materialized_view') }} "
            "select count(*) as n from {{ ref('customers') }}",
        }

    def test_deferred_upstream(self, project):
        run_dbt(["run", "-s", "customers", "--vars", "{env: prod}"])
        state = copy_state(project)
        _, log = run_dbt_and_capture(
            [
                "run",
                "-s",
                "customer_count",
                "--defer",
                "--favor-state",
                "--state",
                state,
            ],
            expect_pass=False,
        )
        assert "deferred" in log
        assert schema_triggers_on(project, "customers_prod") == 0


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewDeferredThroughEphemeral:
    """The deferral check also covers an upstream reached through an ephemeral model."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "customers.sql": "{{ config(materialized='table', "
            "alias='customers_' ~ var('env', 'dev')) }} select 1 as customer_id",
            "eph.sql": "{{ config(materialized='ephemeral') }} "
            "select * from {{ ref('customers') }}",
            "customer_count.sql": "{{ config(materialized='materialized_view') }} "
            "select count(*) as n from {{ ref('eph') }}",
        }

    def test_deferred_behind_ephemeral(self, project):
        run_dbt(["run", "-s", "customers", "--vars", "{env: prod}"])
        state = copy_state(project)
        # A stale dev copy exists, but --favor-state reads prod
        run_dbt(["run", "-s", "customers"])
        _, log = run_dbt_and_capture(
            [
                "run",
                "-s",
                "customer_count",
                "--defer",
                "--favor-state",
                "--state",
                state,
            ],
            expect_pass=False,
        )
        assert "deferred" in log
        assert schema_triggers_on(project, "customers_%") == 0


@pytest.mark.usefixtures("requires_triggers")
class TestMaterializedViewExternalSourceRejected:
    """A source with an external location is refused, even if a table with its name exists.
    The check runs before anything reads the location, so it doesn't need to exist."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": """
version: 2
sources:
  - name: files
    schema: "{{ target.schema }}"
    meta:
      external_location: "s3://unused/events.parquet"
    tables:
      - name: events
""",
            "event_count.sql": "{{ config(materialized='materialized_view') }} "
            "select count(*) as n from {{ source('files', 'events') }}",
        }

    def test_external_source(self, project):
        project.run_sql(f"create table {project.test_schema}.events (id int)")
        _, log = run_dbt_and_capture(["run"], expect_pass=False)
        assert "reads an external location" in log
        assert schema_triggers_on(project, "events") == 0
