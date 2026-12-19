import hashlib
import re
import time

import pytest
from dbt_common.exceptions import CompilationError

from dbt.adapters.motherduck.relation import MotherDuckRelation
from dbt.adapters.motherduck.relation_configs import (
    MaterializedViewTrigger,
    MotherDuckMaterializedViewSettings,
)


def relation(schema, identifier):
    return MotherDuckRelation.create(
        database="db", schema=schema, identifier=identifier
    )


ORDERS = relation("raw", "orders")
CUSTOMERS = relation("main", "customers")
COLUMNS = [("customer_id", "INTEGER"), ("total", "DECIMAL(18,3)")]


def config(**settings):
    keyed_upstreams = settings.pop("keyed_upstreams", ())
    return MotherDuckMaterializedViewSettings.parse(**settings).with_definition(
        "select 1", [ORDERS, CUSTOMERS], keyed_upstreams
    )


def triggers_for(cfg, version=None, upstreams=None):
    """The trigger rows a build of `cfg` leaves behind."""
    version = version or cfg.version
    rows = []
    for upstream in upstreams or cfg.upstreams:
        for event in ("insert", "update", "delete"):
            for op in cfg.settings.trigger_ops:
                rows.append(
                    {
                        "trigger_name": f"dbt_mv:main:totals:{event}:{op}:{version}",
                        "schema_name": upstream.schema,
                        "table_name": upstream.identifier,
                    }
                )
    return rows


class TestSettings:
    def test_defaults(self):
        s = MotherDuckMaterializedViewSettings.parse()
        assert (
            s.refresh,
            s.refresh_key,
            s.refresh_strategy,
            s.refresh_key_upstreams,
        ) == (
            "full",
            (),
            "delete+insert",
            None,
        )

    def test_normalizes(self):
        s = MotherDuckMaterializedViewSettings.parse(
            refresh="KEYED",
            refresh_key="customer_id",
            refresh_strategy="Merge",
            refresh_key_upstreams="raw.orders",
        )
        assert s.refresh == "keyed"
        assert s.refresh_key == ("customer_id",)
        assert s.refresh_strategy == "merge"
        assert s.refresh_key_upstreams == ("raw.orders",)
        assert s.trigger_ops == ("merge",)

    def test_empty_refresh_key_upstreams_is_not_unset(self):
        assert (
            MotherDuckMaterializedViewSettings.parse(
                refresh_key_upstreams=[]
            ).refresh_key_upstreams
            == ()
        )

    @pytest.mark.parametrize(
        "kwargs, message",
        [
            ({"refresh": "partial"}, "refresh must be 'full' or 'keyed'"),
            (
                {"refresh_strategy": "append"},
                "refresh_strategy must be 'merge' or 'delete+insert'",
            ),
            ({"refresh": "keyed"}, "refresh='keyed' needs refresh_key"),
        ],
    )
    def test_invalid(self, kwargs, message):
        with pytest.raises(CompilationError, match=re.escape(message)):
            MotherDuckMaterializedViewSettings.parse(**kwargs)

    def test_relation_entry_point(self):
        assert MotherDuckRelation.materialized_view_settings(
            "keyed", ["a", "b"]
        ).refresh_key == ("a", "b")


class TestConfig:
    def test_hashes_match_the_jinja_formula(self):
        cfg = config(
            refresh="keyed",
            refresh_key="customer_id",
            keyed_upstreams=[ORDERS.render()],
        )
        names = "db.main.customers,db.raw.orders"
        assert (
            cfg.definition_hash
            == hashlib.md5(f"1|{names}|select 1".encode()).hexdigest()[:8]
        )
        keyed = "db.raw.orders"
        settings = hashlib.md5(
            f"keyed|delete+insert|customer_id|{keyed}".encode()
        ).hexdigest()[:8]
        assert cfg.settings_hash == settings
        assert cfg.version == f"{cfg.definition_hash}-{settings}"

    def test_full_refresh_ignores_keyed_upstreams(self):
        assert config(keyed_upstreams=[ORDERS.render()]).keyed_upstreams == ()

    def test_quoting_doesnt_matter(self):
        # A relation dbt just created renders with the project's quoting (here none), one
        # read from the catalog quoted
        unquoted = ORDERS.quote(database=False, schema=False, identifier=False)
        assert unquoted.render() == "db.raw.orders"
        s = MotherDuckMaterializedViewSettings.parse(
            refresh="keyed", refresh_key="customer_id"
        )
        a = s.with_definition("select 1", [ORDERS], [ORDERS.render()])
        b = s.with_definition("select 1", [unquoted], [unquoted.render()])
        assert a.version == b.version

    def test_upstream_order_doesnt_matter(self):
        s = MotherDuckMaterializedViewSettings.parse()
        a = s.with_definition("select 1", [ORDERS, CUSTOMERS])
        b = s.with_definition("select 1", [CUSTOMERS, ORDERS])
        assert a.version == b.version

    def test_indexes_change_the_settings_hash_only_when_set(self):
        plain = config()
        assert config(indexes=[]).version == plain.version
        indexed = config(indexes=[{"columns": ["customer_id"], "unique": True}])
        assert indexed.definition_hash == plain.definition_hash
        assert indexed.settings_hash != plain.settings_hash
        assert indexed.settings.indexes == ("unique customer_id",)

    def test_index_normalization(self):
        a = config(indexes=[{"columns": ["A", " b"]}])
        b = config(indexes=[{"columns": ["a", "b"], "unique": False}])
        assert a.version == b.version
        assert config(indexes=[{"columns": "a"}]).settings.indexes == ("a",)

    @pytest.mark.parametrize("index", [{"unique": True}, "a", {"columns": []}])
    def test_invalid_index(self, index):
        with pytest.raises(CompilationError, match="indexes needs 'columns'"):
            config(indexes=[index])


class TestChangeset:
    def test_up_to_date(self):
        cfg = config()
        assert cfg.changeset(triggers_for(cfg), COLUMNS, COLUMNS) is None

    def test_column_case_doesnt_matter(self):
        cfg = config()
        upper = [(n.upper(), t.lower()) for n, t in COLUMNS]
        assert cfg.changeset(triggers_for(cfg), COLUMNS, upper) is None

    def test_settings_change_only_alters(self):
        old = config()
        new = config(refresh_strategy="merge")
        changes = new.changeset(triggers_for(old), COLUMNS, COLUMNS)
        assert not changes.requires_full_refresh
        assert changes.reasons == ["its refresh settings or indexes changed"]

    def test_definition_change_rebuilds(self):
        old = config()
        new = MotherDuckMaterializedViewSettings.parse().with_definition(
            "select 2", [ORDERS, CUSTOMERS]
        )
        changes = new.changeset(triggers_for(old), COLUMNS, COLUMNS)
        assert changes.requires_full_refresh
        assert changes.reasons == ["the model SQL or its upstreams changed"]

    def test_lost_upstream_triggers_rebuild(self):
        cfg = config()
        changes = cfg.changeset(triggers_for(cfg, upstreams=[ORDERS]), COLUMNS, COLUMNS)
        assert changes.requires_full_refresh
        assert "some upstreams lost their triggers" in changes.reasons

    def test_column_change_rebuilds(self):
        cfg = config()
        changes = cfg.changeset(
            triggers_for(cfg), COLUMNS, [*COLUMNS, ("extra", "INTEGER")]
        )
        assert changes.reasons == ["the model's columns changed"]

    def test_no_triggers_rebuilds(self):
        changes = config().changeset([], COLUMNS, COLUMNS)
        assert changes.requires_full_refresh

    @pytest.mark.parametrize("strategy", ["merge", "delete+insert"])
    def test_missing_trigger_rebuilds(self, strategy):
        cfg = config(refresh_strategy=strategy)
        changes = cfg.changeset(triggers_for(cfg)[1:], COLUMNS, COLUMNS)
        assert changes.requires_full_refresh
        assert changes.reasons == ["some of its triggers are missing"]

    def test_missing_trigger_with_a_settings_change_rebuilds(self):
        old = config()
        new = config(refresh_strategy="merge")
        changes = new.changeset(triggers_for(old)[:-1], COLUMNS, COLUMNS)
        assert changes.requires_full_refresh

    def test_mixed_strategies_rebuild(self):
        cfg = config()
        merge = config(refresh_strategy="merge")
        rows = triggers_for(cfg)
        rows[0] = dict(
            rows[0],
            trigger_name=triggers_for(merge, version=cfg.version)[0]["trigger_name"],
        )
        assert cfg.changeset(rows, COLUMNS, COLUMNS).requires_full_refresh

    def test_triggers_from_before_the_version_field_rebuild(self):
        cfg = config()
        legacy = [
            dict(t, trigger_name=t["trigger_name"].rsplit(":", 1)[0])
            for t in triggers_for(cfg)
        ]
        assert cfg.changeset(legacy, COLUMNS, COLUMNS).requires_full_refresh


class TestTriggerName:
    def test_parses_and_decodes(self):
        t = MaterializedViewTrigger.parse("dbt_mv:a%3Ab:c%25d:insert:1_delete:abc-def")
        assert (t.mv_schema, t.mv_identifier, t.event, t.op, t.version) == (
            "a:b",
            "c%d",
            "insert",
            "1_delete",
            "abc-def",
        )
        assert t.prefix == "dbt_mv:a%3Ab:c%25d:"
        assert t.mv_name == "a:b.c%d"

    def test_without_version(self):
        assert MaterializedViewTrigger.parse("dbt_mv:s:v:delete:merge").version is None

    @pytest.mark.parametrize(
        "name", ["dbt_mv__s__v__insert", "other:s:v:insert:merge", "dbt_mv:s:v"]
    )
    def test_not_ours(self, name):
        assert MaterializedViewTrigger.parse(name) is None


class TestStripTrailingSemicolons:
    @pytest.mark.parametrize(
        "sql,expected",
        [
            ("select 1", "select 1"),
            ("select 1;", "select 1"),
            ("select 1 ;; -- done\n;  \n", "select 1"),
            ("select 1;\n-- trailing note\n", "select 1"),
            ("select 1 -- keep;", "select 1 -- keep;"),
            ("select 1 -- note\n;", "select 1 -- note"),
            ("select 1 /* a; */ ;", "select 1 /* a; */"),
            ("select 1; select 2", "select 1; select 2"),
            ("select 1 where s = 'a; -- b'", "select 1 where s = 'a; -- b'"),
            ("select 1 where s = 'it''s; -- b';", "select 1 where s = 'it''s; -- b'"),
            ('select 1 as "x; --y";', 'select 1 as "x; --y"'),
            ("select $$a; -- b$$;", "select $$a; -- b$$"),
            ("select 1 -- note\nfrom t", "select 1 -- note\nfrom t"),
        ],
    )
    def test_strip(self, sql, expected):
        assert MotherDuckRelation.strip_mv_sql(sql) == expected

    def test_comment_of_dashes_is_linear(self):
        # The old regex backtracked exponentially on this
        sql = "select 1; " + "-" * 400 + "\nfrom t"
        start = time.monotonic()
        assert MotherDuckRelation.strip_mv_sql(sql) == sql
        assert time.monotonic() - start < 1


class TestColumnOrder:
    def test_reordered_columns_are_unchanged(self):
        # An enforced contract creates the table in the YAML's column order
        cfg = config()
        assert (
            cfg.changeset(triggers_for(cfg), list(reversed(COLUMNS)), COLUMNS) is None
        )


class TestColumnCollations:
    def test_parses_create_table(self):
        sql = (
            'CREATE TABLE t(id INTEGER PRIMARY KEY, "Na,me" VARCHAR COLLATE nocase, '
            "n2 VARCHAR DEFAULT('a collate b'), d DECIMAL(10,2), "
            'e VARCHAR COLLATE nfc.noaccent, "q""x" VARCHAR COLLATE NOCASE, '
            "CHECK((e != 'x')));"
        )
        assert MotherDuckRelation.column_collations(sql) == {
            "na,me": "nocase",
            "e": "nfc.noaccent",
            'q"x': "nocase",
        }

    def test_no_sql(self):
        assert MotherDuckRelation.column_collations(None) == {}


class TestIndexSignature:
    def test_catalog_and_config_match(self):
        assert MotherDuckRelation.index_signature(
            "[v, id]", True
        ) == MotherDuckRelation.index_signature(["V", '"id"'], True)
        assert MotherDuckRelation.index_signature(
            "[v]", True
        ) != MotherDuckRelation.index_signature(["v"], False)
