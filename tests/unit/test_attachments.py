import multiprocessing
from types import SimpleNamespace

import psycopg
import pytest

from dbt.adapters.motherduck.connections import (
    AttachError,
    MotherDuckConnectionManager,
)
from dbt.adapters.motherduck.credentials import MotherDuckCredentials

SHARE_ID = "2c8e867d-d04e-4ee3-9b5d-48dba15c691f"
SHARE = f"_share/judge/{SHARE_ID}"


class FakeSession:
    """A single attach mode session: `db` is attached, the rest is in `workspace`."""

    def __init__(self, workspace=(), shares=(), attached=None, failures=0):
        # How many md_all_databases() queries fail before one works.
        self.failures = failures
        # name -> path, as duckdb_databases() reports them
        self.attached = {"db": "db"} if attached is None else dict(attached)
        self.workspace = set(workspace)
        self.shares = set(shares)
        self.statements = []

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def fetchall(self):
        return self.rows

    def execute(self, statement):
        statement = (
            statement if isinstance(statement, str) else statement.as_string(None)
        )
        self.statements.append(statement)
        self.rows = []
        if statement.startswith("select alias from md_attached_databases"):
            self.rows = [(name,) for name in self.attached]
        elif statement.startswith("select database_name, path"):
            self.rows = list(self.attached.items())
        elif statement.startswith("select alias, fully_qualified_name"):
            if self.failures:
                self.failures -= 1
                raise psycopg.errors.InternalError_("md_all_databases is unavailable")
            self.rows = [(name, f"md:{name}") for name in sorted(self.workspace)] + [
                (name, f"md:{path}")
                for name, path in self.attached.items()
                if path.startswith("_share/")
            ]
        elif statement.startswith("attach"):
            target = statement.split("'")[1].removeprefix("md:")
            if target in self.shares:
                self.attached.setdefault(target.split("/")[1], target)
            elif target in self.workspace:
                self.attached[target] = target
            else:
                raise psycopg.errors.InternalError_(
                    f'Catalog Error: no database/share named "{target}" found'
                )
        return self


@pytest.fixture
def manager():
    credentials = MotherDuckCredentials(
        host="example.com", token="secret", database="db", schema="main"
    )
    return MotherDuckConnectionManager(
        SimpleNamespace(credentials=credentials), multiprocessing.get_context("spawn")
    )


@pytest.fixture
def warnings(monkeypatch):
    messages = []
    monkeypatch.setattr(
        "dbt.adapters.motherduck.connections.AdapterLogger",
        lambda name: SimpleNamespace(
            warning=messages.append, debug=lambda message: None
        ),
    )
    return messages


def test_share_is_attached_by_url_under_its_share_name(manager, warnings):
    session = FakeSession(workspace={"other"}, shares={SHARE})
    manager._attach_databases(session, ("db", "other", SHARE))
    assert session.attached == {"db": "db", "other": "other", "judge": SHARE}
    assert f"attach if not exists 'md:{SHARE}'" in session.statements
    # The share name is never attached by name: it is not in the workspace.
    assert "attach 'md:judge'" not in session.statements
    assert warnings == []


def test_share_shadowing_a_workspace_database_warns_once_per_run(manager, warnings):
    for _ in range(2):
        session = FakeSession(workspace={"Judge"}, shares={SHARE})
        manager._attach_databases(session, ("db", SHARE))
        assert session.attached["judge"] == SHARE
    assert len(warnings) == 1
    assert "The share 'judge' from attach_databases" in warnings[0]
    assert "'Judge' (md:Judge)" in warnings[0]
    assert "reads the share" in warnings[0]
    assert SHARE_ID not in warnings[0]


def test_shadowing_check_that_failed_is_retried_on_the_next_connection(
    manager, warnings
):
    manager._attach_databases(
        FakeSession(workspace={"judge"}, shares={SHARE}, failures=1), ("db", SHARE)
    )
    assert warnings == []
    for _ in range(2):
        manager._attach_databases(
            FakeSession(workspace={"judge"}, shares={SHARE}), ("db", SHARE)
        )
    assert len(warnings) == 1


def test_share_is_attached_by_its_normalized_path(manager, warnings):
    session = FakeSession(shares={SHARE})
    manager._attach_databases(session, ("db", f"MD:_SHARE/judge/{SHARE_ID.upper()}"))
    assert f"attach if not exists 'md:{SHARE}'" in session.statements
    assert session.attached["judge"] == SHARE


def test_share_that_cannot_be_attached_names_the_url(manager):
    with pytest.raises(AttachError) as error:
        manager._attach_databases(FakeSession(), ("db", SHARE))
    assert "Could not attach the share 'judge' from attach_databases" in str(
        error.value
    )
    assert "has access to the share" in str(error.value)


def test_share_name_taken_by_something_else_fails(manager):
    session = FakeSession(shares={SHARE}, attached={"db": "db", "judge": "judge"})
    with pytest.raises(AttachError) as error:
        manager._attach_databases(session, ("db", SHARE))
    assert "already attached to 'judge'" in str(error.value)


def test_missing_declared_database_hints_at_share_urls(manager):
    manager.profile.credentials.attach_databases.append("Judge")
    with pytest.raises(AttachError) as error:
        manager._attach_databases(FakeSession(), ("db", "judge"))
    assert 'no database/share named "judge" found' in str(error.value)
    assert "md:_share/judge/<share id>" in str(error.value)


def test_missing_discovered_database_does_not_fail_the_session(manager):
    # Another user of the same project may be the one with access to `judge`.
    session = FakeSession(workspace={"other"})
    manager._attach_databases(session, ("db", "judge", "other"))
    assert session.attached == {"db": "db", "other": "other"}


def test_other_attach_errors_still_fail_the_session(manager):
    session = FakeSession()

    def execute(statement, original=session.execute):
        text = statement if isinstance(statement, str) else statement.as_string(None)
        if text.startswith("attach"):
            raise psycopg.errors.InternalError_("IO Error: the duckling is gone")
        return original(statement)

    session.execute = execute
    with pytest.raises(psycopg.Error, match="duckling is gone"):
        manager._attach_databases(session, ("db", "judge"))


def databases_in_project(attach_databases, node_databases):
    from dbt.adapters.motherduck.impl import MotherDuckAdapter

    credentials = MotherDuckCredentials(
        host="example.com",
        token="secret",
        database="db",
        schema="main",
        attach_databases=attach_databases,
    )
    nodes = {
        f"model.project.m{index}": SimpleNamespace(
            unique_id=f"model.project.m{index}",
            is_ephemeral=False,
            is_relational=True,
            database=database,
            defer_relation=None,
        )
        for index, database in enumerate(node_databases)
    }
    adapter = SimpleNamespace(
        config=SimpleNamespace(credentials=credentials),
        get_macro_resolver=lambda: SimpleNamespace(nodes=nodes),
        _reject_share_url=MotherDuckAdapter._reject_share_url,
    )
    return MotherDuckAdapter._get_databases_in_project(adapter)


def test_declared_share_owns_its_name_in_the_project():
    # Sources say `database: judge`; the session attaches the URL instead of the name.
    assert databases_in_project([f"md:{SHARE}"], ["db", "Judge", "other"]) == (
        "db",
        SHARE,
        "other",
    )


def test_share_urls_are_normalized_to_one_path_per_share():
    share_id = SHARE.rsplit("/", 1)[1]
    assert databases_in_project(
        [
            # Any prefix, any case of the share id, and repeats are one share.
            f"md:_share/hatchery-data/{share_id.upper()}",
            f"_share/hatchery-data/{share_id}",
            f"md:{SHARE}",
        ],
        [],
    ) == ("db", f"_share/hatchery-data/{share_id}", SHARE)


def test_database_names_compare_like_dbt_core_compares_them():
    # straße and strasse are different databases, Other and other are the same
    assert databases_in_project(
        [], ["Straße", "strasse", "STRAßE", "Other", "other"]
    ) == (
        "db",
        "Other",
        "strasse",
        "Straße",
    )


def test_share_url_as_a_node_database_says_what_to_do():
    from dbt_common.exceptions import DbtRuntimeError

    with pytest.raises(DbtRuntimeError) as error:
        databases_in_project([], [f"md:{SHARE}"])
    assert "model.project.m0 sets its database to a share URL" in str(error.value)
    assert "share name 'judge'" in str(error.value)
    assert SHARE_ID not in str(error.value)


def test_flight_attaches_only_what_the_worker_session_attached():
    from dbt.adapters.motherduck.impl import MotherDuckAdapter

    adapter = SimpleNamespace(
        execute=lambda sql, fetch: (
            None,
            SimpleNamespace(rows=[("db",), ("Other",), ("judge",)]),
        ),
        _get_databases_in_project=lambda: ("db", "no_access", "other", SHARE),
    )
    assert MotherDuckAdapter._get_databases_attached(adapter) == ["db", "other", SHARE]
