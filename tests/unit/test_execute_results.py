import multiprocessing
from decimal import Decimal
from types import SimpleNamespace

import pytest

from dbt.adapters.motherduck.connections import MotherDuckConnectionManager
from dbt.adapters.motherduck.credentials import MotherDuckCredentials


class FakeCursor:
    """A psycopg cursor after a statement that returned only a command tag."""

    def __init__(self, statusmessage, command_tuples):
        self.description = None
        self.statusmessage = statusmessage
        self.pgresult = SimpleNamespace(command_tuples=command_tuples)
        self.closed = False

    def fetchall(self):
        raise AssertionError("a cursor without a result set must not be fetched")

    fetchmany = fetchall

    def close(self):
        self.closed = True


@pytest.fixture
def execute(monkeypatch):
    credentials = MotherDuckCredentials(
        host="example.com", database="db", schema="main", token="unused"
    )
    manager = MotherDuckConnectionManager(
        SimpleNamespace(credentials=credentials), multiprocessing.get_context("spawn")
    )
    monkeypatch.setattr(manager, "_add_query_comment", lambda sql: sql)

    def run(cursor, fetch):
        monkeypatch.setattr(manager, "add_query", lambda *_, **__: (None, cursor))
        response, table = manager.execute("unused", fetch=fetch)
        assert cursor.closed
        return response, table

    return run


@pytest.mark.parametrize(
    "statusmessage, count",
    [
        ("INSERT 0 5", 5),
        ("UPDATE 3", 3),
        ("DELETE 0", 0),
        ("MERGE 4", 4),
        # CREATE TABLE AS
        ("SELECT 7", 7),
    ],
)
def test_fetch_returns_count_from_command_tag(execute, statusmessage, count):
    response, table = execute(FakeCursor(statusmessage, count), fetch=True)
    assert table.column_names == ("Count",)
    assert [tuple(row) for row in table.rows] == [(Decimal(count),)]
    assert response._message == statusmessage
    assert response.rows_affected == count


def test_no_fetch_returns_empty_table(execute):
    _, table = execute(FakeCursor("UPDATE 3", 3), fetch=False)
    assert table.column_names == ()
    assert len(table.rows) == 0


@pytest.mark.parametrize("statusmessage", ["CREATE TABLE", "DROP VIEW", "SET"])
def test_fetch_on_tag_without_count_returns_empty_table(execute, statusmessage):
    response, table = execute(FakeCursor(statusmessage, None), fetch=True)
    assert table.column_names == ()
    assert len(table.rows) == 0
    assert response.rows_affected is None
