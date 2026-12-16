import json
from contextlib import contextmanager
from pathlib import Path
from shutil import copyfile
from types import SimpleNamespace
from uuid import uuid4

import pytest
from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.exceptions import FailedToConnectError
from dbt.tests.util import get_connection, run_dbt, run_dbt_and_capture
from dbt_common.exceptions import DbtDatabaseError
from psycopg import sql


class TestConfiguredAttachments:
    @pytest.fixture(scope="class")
    def other_database(self, temporary_database):
        with temporary_database() as name:
            yield name

    @pytest.fixture(scope="class")
    def unrelated_database(self, temporary_database):
        with temporary_database() as name:
            yield name

    @pytest.fixture(scope="class")
    def profile_data(self, profile_data, other_database):
        return {
            **profile_data,
            "attach_databases": [
                other_database,
                other_database.upper(),
                profile_data["database"].upper(),
            ],
        }

    def test_configured_attachments_survive_reconnect(
        self, connection_adapter, other_database, unrelated_database
    ):
        adapter = connection_adapter

        def check_session(handle):
            assert handle.execute(
                "select current_setting('motherduck_attach_mode'), current_database()"
            ).fetchone() == ("single", adapter.config.credentials.database)
            attached = [
                row[0].casefold()
                for row in handle.execute("select alias from md_attached_databases()")
            ]
            assert attached.count(other_database.casefold()) == 1
            assert unrelated_database.casefold() not in attached

        with adapter.connection_named("attachments"):
            connection = adapter.connections.get_thread_connection()
            original = connection.handle
            unrelated = adapter.Relation.create(database=unrelated_database)
            adapter.is_ducklake(unrelated)
            check_session(original)
            original.close()
            with pytest.raises(DbtDatabaseError, match="closed"):
                adapter.execute("select 42")
            assert original.closed
            assert connection.state == ConnectionState.CLOSED

        with adapter.connection_named("reattach"):
            handle = adapter.connections.get_thread_connection().handle
            assert handle is not original
            check_session(handle)

    def test_missing_attachment_does_not_create_database(
        self, connection_adapter, admin_connection
    ):
        missing = "dbt_motherduck_missing_" + uuid4().hex
        adapter = connection_adapter
        adapter.config.credentials.attach_databases.append(missing)
        with adapter.connection_named("missing_attachment"):
            with pytest.raises(FailedToConnectError, match=missing):
                # Accessing .handle is what resolves the LazyHandle and connects.
                _ = adapter.connections.get_thread_connection().handle
            connection = adapter.connections.get_thread_connection()
            assert connection.state == ConnectionState.FAIL
            assert connection.handle is None
        assert admin_connection.execute(
            "select count(*) from md_all_databases() where alias = %s", (missing,)
        ).fetchone() == (0,)


class TestDiscoveredAttachments:
    @pytest.fixture(scope="class")
    def source_database(self, temporary_database, admin_connection):
        with temporary_database() as name:
            admin_connection.execute(
                sql.SQL("create table {}.main.inputs as select id: 1").format(
                    sql.Identifier(name)
                )
            )
            yield name

    @pytest.fixture(scope="class")
    def output_database(self, temporary_database, database_type):
        kind = "native" if database_type == "ducklake" else "ducklake"
        with temporary_database(kind=kind) as name:
            yield name

    @pytest.fixture(scope="class")
    def extra_database(self, temporary_database, admin_connection):
        with temporary_database() as name:
            admin_connection.execute(
                sql.SQL("create table {}.main.lookup as select amount: 10").format(
                    sql.Identifier(name)
                )
            )
            yield name

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, extra_database):
        return {**dbt_profile_target, "attach_databases": [extra_database]}

    @pytest.fixture(scope="class")
    def project_config_update(self, source_database, output_database, extra_database):
        return {
            "vars": {
                "source_database": source_database,
                "output_database": output_database,
                "extra_database": extra_database,
            },
            "seeds": {"+database": output_database},
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"attached_seed.csv": "id,factor\n1,2\n"}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {
            "attached_snapshot.sql": """
{% snapshot attached_snapshot %}
{{ config(database=var('output_database'), unique_key='id',
          strategy='check', check_cols=['id']) }}
select * from {{ source('remote', 'inputs') }}
{% endsnapshot %}
"""
        }

    @pytest.fixture(scope="class")
    def models(self):
        models = {
            "sources.yml": """
version: 2
sources:
  - name: remote
    database: "{{ var('source_database') }}"
    schema: main
    tables:
      - name: inputs
  - name: files
    database: missing_file_catalog
    tables:
      - name: numbers
        config:
          meta:
            external_location: 'range(1)'
""",
            "attached_function.sql": """
{{ config(materialized='table_function', database=var('output_database')) }}
select * from {{ source('remote', 'inputs') }}
""",
            "ephemeral.sql": """
{{ config(materialized='ephemeral', database='missing_ephemeral_catalog') }}
select offset_value: 0
""",
        }
        for name, upstream in (
            ("from_source", "source('remote', 'inputs')"),
            ("from_function", "ref('attached_function')"),
        ):
            suffix = "()" if name == "from_function" else ""
            models[f"{name}.sql"] = (
                "{{ config(materialized='table', database=var('output_database')) }}\n"
                "select value: inputs.id + seed.factor + extra.amount + ep.offset_value\n"
                f"from {{{{ {upstream} }}}}{suffix} inputs\n"
                "join {{ ref('attached_seed') }} seed using (id)\n"
                "cross join \"{{ var('extra_database') }}\".main.lookup extra\n"
                "cross join {{ ref('ephemeral') }} ep\n"
                "cross join {{ source('files', 'numbers') }} file"
            )
        return models

    def test_sources_targets_workers_and_catalog(
        self, project, source_database, output_database, extra_database
    ):
        assert len(run_dbt(["build", "--threads", "2"])) == 5
        assert len(run_dbt(["snapshot"])) == 1
        adapter = project.adapter
        with get_connection(adapter) as connection:
            attached = {
                row[0]
                for row in connection.handle.execute(
                    "select alias from md_attached_databases()"
                )
            }
            assert {
                project.database,
                source_database,
                output_database,
                extra_database,
            } <= attached
            assert "missing_file_catalog" not in attached
            assert "missing_ephemeral_catalog" not in attached
            for name in ("from_source", "from_function"):
                relation = adapter.Relation.create(
                    database=output_database,
                    schema=project.test_schema,
                    identifier=name,
                )
                assert connection.handle.execute(
                    f"select * from {relation}"
                ).fetchall() == [(13,)]
        catalog = run_dbt(["docs", "generate"])
        assert (
            catalog.sources["source.test.remote.inputs"].metadata.database
            == source_database
        )
        for name in ("from_source", "from_function"):
            assert (
                catalog.nodes[f"model.test.{name}"].metadata.database == output_database
            )
        assert (
            catalog.nodes["seed.test.attached_seed"].metadata.database
            == output_database
        )
        assert (
            catalog.nodes["snapshot.test.attached_snapshot"].metadata.database
            == output_database
        )


class TestDeferredAttachments:
    @pytest.fixture(scope="class")
    def state_database(self, temporary_database):
        with temporary_database() as name:
            yield name

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream.sql": """
{{ config(materialized='table', database=var('output_database', target.database)) }}
select id: 41
""",
            "downstream.sql": """
{{ config(materialized='table') }}
select id: id + 1 from {{ ref('upstream') }}
""",
        }

    def test_deferred_database_is_attached(self, project, state_database, tmp_path):
        assert (
            len(
                run_dbt(
                    [
                        "run",
                        "--select",
                        "upstream",
                        "--vars",
                        json.dumps({"output_database": state_database}),
                    ]
                )
            )
            == 1
        )
        state = tmp_path / "state"
        state.mkdir()
        copyfile(
            Path(str(project.project_root)) / "target" / "manifest.json",
            state / "manifest.json",
        )
        results = run_dbt(
            [
                "run",
                "--select",
                "downstream",
                "--defer",
                "--favor-state",
                "--state",
                str(state),
            ]
        )
        assert len(results) == 1
        relation = project.adapter.Relation.create(
            database=project.database,
            schema=project.test_schema,
            identifier="downstream",
        )
        assert project.run_sql(f"select * from {relation}", fetch="all") == [(42,)]
        with get_connection(project.adapter) as connection:
            attached = {
                row[0]
                for row in connection.handle.execute(
                    "select alias from md_attached_databases()"
                )
            }
            assert state_database in attached


class TestDatabaseThatCannotBeAttached:
    """One project can run as several users, each with access to some databases.

    MotherDuck reports a database the user cannot access like one that does not exist.
    """

    @pytest.fixture(scope="class")
    def missing_database(self):
        return "dbt_motherduck_missing_" + uuid4().hex

    @pytest.fixture(scope="class")
    def project_config_update(self, missing_database):
        return {"vars": {"missing_database": missing_database}}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": """
version: 2
sources:
  - name: remote
    database: "{{ var('missing_database') }}"
    schema: main
    tables:
      - name: inputs
""",
            "local.sql": "{{ config(materialized='table') }}\nselect id: 1",
            "reads_missing.sql": """
{{ config(materialized='table') }}
select * from {{ source('remote', 'inputs') }}
""",
            "writes_missing.sql": """
{{ config(materialized='table', database=var('missing_database')) }}
select id: 1
""",
        }

    def test_only_the_nodes_that_use_it_fail(self, project, missing_database):
        assert len(run_dbt(["build", "--select", "local"])) == 1
        results = run_dbt(["run", "--exclude", "writes_missing"], expect_pass=False)
        statuses = {result.node.name: result.status for result in results}
        assert statuses == {"local": "success", "reads_missing": "error"}
        message = next(r.message for r in results if r.node.name == "reads_missing")
        assert f"{missing_database}.main" in message
        run_dbt(["docs", "generate", "--select", "local"])

    def test_writing_to_it_says_it_is_not_attached(self, project, missing_database):
        with pytest.raises(Exception) as error:
            run_dbt(["run", "--select", "writes_missing"])
        assert f"dbt could not attach the database '{missing_database}'" in str(
            error.value
        )
        assert "Nested schemas" not in str(error.value)


class UnattachedShares:
    """Two shares that are not attached to the workspace, read through their URLs.

    `shadowing` has the name of a workspace database, so reading it by name alone
    would return that database's rows. Nothing in the workspace has the name of
    `unattached`, so an attach that reached the workspace would add it there.
    """

    @pytest.fixture(scope="class")
    def create_share(self, temporary_database, admin_connection):
        @contextmanager
        def create(name, row_id):
            # name=None names the share after its own database, plus a suffix.
            with temporary_database() as database:
                name = name or database + "_share"
                admin_connection.execute(
                    sql.SQL("create table {}.main.inputs as select id: {}").format(
                        sql.Identifier(database), sql.Literal(row_id)
                    )
                )
                url = admin_connection.execute(
                    sql.SQL(
                        "create share {} from {} (access restricted, visibility hidden)"
                    ).format(sql.Identifier(name), sql.Identifier(database))
                ).fetchone()[0]
                try:
                    yield SimpleNamespace(name=name, url=url)
                finally:
                    admin_connection.execute(
                        sql.SQL("drop share {}").format(sql.Identifier(name))
                    )

        return create

    @pytest.fixture(scope="class")
    def shadowing(self, create_share, temporary_database, admin_connection):
        with temporary_database() as workspace_database:
            admin_connection.execute(
                sql.SQL("create table {}.main.inputs as select id: 100").format(
                    sql.Identifier(workspace_database)
                )
            )
            with create_share(workspace_database, 1) as share:
                yield share

    @pytest.fixture(scope="class")
    def unattached(self, create_share):
        with create_share(None, 2) as share:
            yield share

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, shadowing, unattached):
        return {
            **dbt_profile_target,
            "attach_databases": [shadowing.url, unattached.url],
        }

    @pytest.fixture(scope="class")
    def project_config_update(self, shadowing, unattached):
        return {"vars": {"shadowing": shadowing.name, "unattached": unattached.name}}

    sources = """
version: 2
sources:
  - name: shadowing
    database: "{{ var('shadowing') }}"
    schema: main
    tables:
      - name: inputs
  - name: unattached
    database: "{{ var('unattached') }}"
    schema: main
    tables:
      - name: inputs
"""

    @staticmethod
    def assert_rows(project, model, expected):
        rows = project.run_sql(
            f"select id from {{database}}.{{schema}}.{model} order by id", fetch="all"
        )
        assert [row[0] for row in rows] == expected

    @staticmethod
    def assert_workspace_unchanged(admin_connection, unattached):
        # Single attach mode attaches to the session only. In workspace mode the
        # share would now be attached to the workspace under its share name.
        assert admin_connection.execute(
            "select count(*) from md_all_databases() where alias = %s",
            (unattached.name,),
        ).fetchone() == (0,)


class TestUnattachedShareSources(UnattachedShares):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": self.sources,
            "as_table.sql": "{{ config(materialized='table') }}\n"
            "select * from {{ source('shadowing', 'inputs') }}",
            "as_view.sql": "{{ config(materialized='view') }}\n"
            "select * from {{ source('shadowing', 'inputs') }}",
            "from_unattached.sql": "{{ config(materialized='table') }}\n"
            "select * from {{ source('unattached', 'inputs') }}",
        }

    def test_shares_are_read_by_url_under_their_share_names(
        self, project, shadowing, unattached, admin_connection
    ):
        results, output = run_dbt_and_capture(["build", "--threads", "2"])
        assert len(results) == 3
        # The share wins over the workspace database of the same name.
        self.assert_rows(project, "as_table", [1])
        self.assert_rows(project, "as_view", [1])
        self.assert_rows(project, "from_unattached", [2])
        assert f"The share '{shadowing.name}' from attach_databases" in output
        # The URL of a share that is not restricted is all it takes to attach it.
        for share in (shadowing, unattached):
            assert share.url.rsplit("/", 1)[1] not in output
        with get_connection(project.adapter) as connection:
            assert connection.handle.execute(
                "select path from duckdb_databases() where database_name = %s",
                (shadowing.name,),
            ).fetchone() == (shadowing.url.removeprefix("md:"),)
        run_dbt(["docs", "generate"])
        self.assert_workspace_unchanged(admin_connection, unattached)


@pytest.mark.flights
class TestUnattachedSharesFromPythonModel(UnattachedShares):
    """A Flight is a session of its own, and attaches what the workers attach."""

    @pytest.fixture(scope="class")
    def other_database(self, temporary_database, admin_connection):
        # Not the profile database: the Flight only sees it once it attaches it.
        with temporary_database() as name:
            admin_connection.execute(
                sql.SQL("create table {}.main.inputs as select id: 3").format(
                    sql.Identifier(name)
                )
            )
            yield name

    @pytest.fixture(scope="class")
    def project_config_update(self, shadowing, unattached, other_database):
        return {
            "vars": {
                "shadowing": shadowing.name,
                "unattached": unattached.name,
                "other": other_database,
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": self.sources
            + """
  - name: other
    database: "{{ var('other') }}"
    schema: main
    tables:
      - name: inputs
""",
            "as_python.py": """
def model(dbt, session):
    dbt.config(materialized="table")
    return (
        dbt.source("shadowing", "inputs")
        .union(dbt.source("unattached", "inputs"))
        .union(dbt.source("other", "inputs"))
    )
""",
        }

    def test_flight_attaches_shares_and_databases_to_its_own_session(
        self, project, unattached, admin_connection
    ):
        assert len(run_dbt(["run"])) == 1
        # 1, not 100: the share, not the workspace database with its name.
        self.assert_rows(project, "as_python", [1, 2, 3])
        self.assert_workspace_unchanged(admin_connection, unattached)


class TestUnattachedShareByName(UnattachedShares):
    @pytest.fixture(scope="class")
    def share(self, unattached):
        return unattached.name

    def test_share_name_alone_points_at_the_share_url(self, connection_adapter, share):
        adapter = connection_adapter
        adapter.config.credentials.attach_databases.append(share)
        with (
            adapter.connection_named("share_by_name"),
            pytest.raises(FailedToConnectError) as error,
        ):
            _ = adapter.connections.get_thread_connection().handle
        assert f"md:_share/{share}/<share id>" in str(error.value)
