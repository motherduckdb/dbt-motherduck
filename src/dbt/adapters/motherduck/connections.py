import re
from contextlib import contextmanager, suppress
from os import dup
from socket import SHUT_RDWR, socket
from threading import Event, Thread
from time import perf_counter
from traceback import format_exc
from typing import NamedTuple

import psycopg
import sqlparse
from dbt.adapters.contracts.connection import AdapterResponse, ConnectionState
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.events.types import (
    ConnectionUsed,
    Rollback,
    RollbackFailed,
    SQLQuery,
    SQLQueryStatus,
)
from dbt.adapters.exceptions import FailedToConnectError
from dbt.adapters.sql import SQLConnectionManager
from dbt_common.clients.agate_helper import empty_table, table_from_data_flat
from dbt_common.events.contextvars import get_node_info
from dbt_common.events.functions import fire_event
from dbt_common.exceptions import DbtDatabaseError, DbtInternalError, DbtRuntimeError
from dbt_common.utils import cast_to_str
from psycopg import sql as pg_sql
from sqlparse import lexer

from dbt.adapters.motherduck.__version__ import version
from dbt.adapters.motherduck.browser_auth import (
    OAUTH_CLIENT_ID,
    BrowserAuthenticator,
    BrowserAuthError,
    redact,
)
from dbt.adapters.motherduck.credentials import parse_share_url, redact_share_ids

# libpq drops the server's SQLSTATE for errors raised while connecting, so a
# rejected token can only be recognized by the MotherDuck PG endpoint's messages.
AUTH_FAILURE_MESSAGES = (
    # The password is not a MotherDuck token at all.
    "invalid username/password",
    # The endpoint reports these as invalid_password (28P01).
    "Invalid token or user",
    "Jwt is expired",
    "user not found",
    "not authenticated",
)

# Startup options for every MotherDuck PG endpoint connection.
# return_pg_command_tags=on: DML and DDL send a Postgres command tag with the
# affected-row count (UPDATE 3, MERGE 3, SELECT 5 for CTAS) instead of DuckDB's
# Count/Success result sets.
CONNECTION_OPTIONS = "-c attach_mode=single -c return_pg_command_tags=on"


class MotherDuckConnectionManager(SQLConnectionManager):
    TYPE = "motherduck"

    def __init__(self, profile, mp_context):
        super().__init__(profile, mp_context)
        self.invocation_canceled = Event()
        # dbt-motherduck connects to MotherDuck on single attach mode
        # https://motherduck.com/docs/key-tasks/authenticating-and-connecting-to-motherduck/attach-modes/
        # this callback is set by the MotherDuckAdapter (which owns the connection) and
        # returns which databases are needed to run the dbt project.
        self.databases_needed_callback = self._uninitialized_databases_needed
        # Shares already checked against workspace database names, to warn once per run instead of per thread.
        self._shares_tested_for_shadowing = set()
        # Shared by all threads so `authenticator: externalbrowser` logs in once per run.
        self.browser_authenticator = BrowserAuthenticator(
            canceled=self.invocation_canceled
        )

    def open(self, connection):
        # Runs on the thread that will use the connection, the first time it needs it.
        if self.invocation_canceled.is_set():
            raise DbtRuntimeError(
                "The dbt invocation was cancelled. No further MotherDuck connections will be opened."
            )
        if connection.state == ConnectionState.OPEN:
            return connection
        credentials = connection.credentials
        databases = self.databases_needed_callback()
        handle = None
        setting_name = None
        try:
            handle = self._connect(credentials)

            # register the handle before any queries run so canceling the invocation
            # can close the connection
            with self.lock:
                if self.invocation_canceled.is_set():
                    handle.close()
                    raise DbtRuntimeError(
                        "The dbt invocation was cancelled. No further MotherDuck connections will be opened."
                    )
                connection.handle = handle
                connection.state = ConnectionState.OPEN
            self._attach_databases(handle, databases)
            with handle.cursor() as cursor:
                for setting_name, value in credentials.settings.items():
                    # Like dbt-duckdb, let DuckDB cast string values to setting types.
                    cursor.execute(
                        pg_sql.SQL("SET {} = {}").format(
                            pg_sql.Identifier(setting_name), pg_sql.Literal(str(value))
                        )
                    )
        except (psycopg.Error, BrowserAuthError, AttachError) as exc:
            if handle is not None:
                handle.close()
            connection.handle = None
            connection.state = ConnectionState.FAIL
            message = str(exc)
            if setting_name is not None:
                message = (
                    f"Could not apply MotherDuck setting {setting_name!r}: {message}"
                )
            raise FailedToConnectError(self._redact(message, credentials)) from None
        return connection

    def release(self):
        # Runs on the thread that owns the connection, when it is done with it.
        # default .release() just .close()s the connections,
        # we want to reuse them within a dbt thread.
        # .set_connection_name() will find open connections per thread if they are not closed
        connection = self.get_if_exists()

        # only execute if connection is open
        if connection is None:
            return
        if connection.state == ConnectionState.FAIL:
            self.clear_thread_connection()
            return
        if connection.state != ConnectionState.OPEN:
            return
        if self.invocation_canceled.is_set():
            # Close right away without undoing the open transaction first: MotherDuck
            # drops it when the connection closes.
            connection.handle.close()
            connection.transaction_open = False
            connection.state = ConnectionState.CLOSED
            return

        try:
            handle = connection.handle
            status = handle.info.transaction_status
            # something closed the transaction without updating dbt transaction state
            if handle.closed or status == psycopg.pq.TransactionStatus.UNKNOWN:
                connection.transaction_open = False
                self.close(connection)
                return

            if status == psycopg.pq.TransactionStatus.ACTIVE:
                raise DbtInternalError(
                    "The MotherDuck connection is not ready for release: "
                    "a query is still in progress. "
                    "This should never happen. Please contact MotherDuck support at support@motherduck.com."
                )
            if handle.pgconn.pipeline_status != psycopg.pq.PipelineStatus.OFF:
                raise DbtInternalError(
                    "The MotherDuck connection is not ready for release: "
                    "pipeline mode is still enabled. "
                    "This should never happen. Please contact MotherDuck support at support@motherduck.com."
                )

            if (
                connection.transaction_open
                and status == psycopg.pq.TransactionStatus.IDLE
            ):
                raise DbtInternalError(
                    "dbt expects an open transaction, but MotherDuck reports no open transaction. "
                    "A custom macro or hook may have run COMMIT or ROLLBACK directly. "
                    "Use adapter.commit() for commits and let dbt handle rollback on failure. "
                    "If this persists, contact MotherDuck support at support@motherduck.com."
                )
            if not connection.transaction_open and status in {
                psycopg.pq.TransactionStatus.INTRANS,
                psycopg.pq.TransactionStatus.INERROR,
            }:
                raise DbtInternalError(
                    "MotherDuck reports an open transaction that dbt is not tracking. "
                    "A custom macro or hook may have run BEGIN directly. "
                    "Use a statement block with auto_begin=True instead of raw BEGIN "
                    "so dbt can track the transaction. "
                    "If this persists, contact MotherDuck support at support@motherduck.com."
                )

            if connection.transaction_open:
                with self.exception_handler("ROLLBACK"):
                    fire_event(
                        Rollback(
                            conn_name=cast_to_str(connection.name),
                            node_info=get_node_info(),
                        )
                    )
                    # dbt's rollback helper suppresses errors, which is unsafe for reuse.
                    handle.rollback()
            connection.transaction_open = False
            if handle.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                self.close(connection)
        except Exception:
            connection.transaction_open = False
            try:
                self.close(connection)
            finally:
                self.clear_thread_connection()
            raise

    # What happens when a run is cancelled (Ctrl-C, or --fail-fast after a model
    # fails):
    #
    #   dbt's main thread            each model's thread        MotherDuck
    #   -----------------            -------------------        ----------
    #                                sent a query, waiting ---> runs the query
    #                                for the result
    #   cancel_open():
    #     refuse new queries and
    #     new connections
    #     cancel(), for each model's
    #     connection:
    #       ask MotherDuck to stop -- cancellation request ---> stops the query
    #       the query, in the
    #       background and without
    #       waiting for an answer
    #       (_send_cancel_request)
    #       cut the connection ----> the wait ends with a
    #                                "connection closed" error;
    #                                closes its own connection
    #                                and finishes
    #   wait for all model <-------- done
    #   threads to finish
    #
    # The main thread never closes a connection that a model's thread is using: that
    # thread may be reading from it at that moment, and closing the connection under
    # it can crash the whole process.
    def cancel_open(self):
        # Runs on dbt's main thread.
        # Refuse new queries and connections first, so nothing new starts while the
        # running ones are being stopped. dbt then waits for the model threads to
        # finish.
        self.invocation_canceled.set()
        this_connection = self.get_if_exists()
        names = []
        with self.lock:
            for connection in list(self.thread_connections.values()):
                if connection is this_connection:
                    continue
                # Check state first: reading an INIT handle would open a lazy connection.
                if connection.state == ConnectionState.OPEN:
                    self.cancel(connection)
                if connection.name is not None:
                    names.append(connection.name)
        return names

    def cancel(self, connection):
        # This runs on dbt's main thread, not on the thread that uses the connection,
        # so it must not close the connection: that thread may be reading from it at
        # that moment, and closing it underneath can crash the process. Instead, make
        # the running query fail; the thread that uses the connection then closes it.
        handle = connection.handle
        # Ask MotherDuck to stop the query, in the background and without waiting for
        # an answer. The request is encrypted like the connection itself, which needs
        # libpq 17 or newer (psycopg-binary bundles it). If the request can't be sent
        # or gets lost, MotherDuck still stops the query once the connection is gone.
        with suppress(Exception):
            Thread(
                target=_send_cancel_request,
                args=(handle.pgconn.cancel_conn(),),
                daemon=True,
            ).start()
        try:
            # Cut the connection, so the thread waiting for the result gets a
            # "connection closed" error right away. We cut it through a second handle
            # to the same network connection; closing our handle afterwards leaves the
            # one that thread holds untouched until it closes it itself.
            with socket(fileno=dup(handle.fileno())) as sock:
                sock.shutdown(SHUT_RDWR)
        except Exception as exc:
            message = self._redact(str(exc), connection.credentials)
            # Log as info, not as a warning, so --warn-error doesn't turn this into an
            # error.
            AdapterLogger("MotherDuck").info(
                f"Could not interrupt connection '{connection.name}' during cancellation: {message}. "
                "Continuing cancelling the remaining connections."
            )

    def execute(
        self, sql, auto_begin=False, fetch=False, limit=None, allow_when_canceled=False
    ):
        with self.exception_handler(sql):
            _, cursor = self.add_query(
                self._add_query_comment(sql),
                auto_begin,
                allow_when_canceled=allow_when_canceled,
            )
            try:
                response = self.get_response(cursor)
                table = (
                    self.get_result_from_cursor(cursor, limit)
                    if fetch
                    else empty_table()
                )
                return response, table
            finally:
                cursor.close()

    def add_query(
        self,
        sql,
        auto_begin=True,
        bindings=None,
        abridge_sql_log=False,
        retryable_exceptions=(),
        retry_limit=1,
        allow_when_canceled=False,
    ):
        if self.invocation_canceled.is_set() and not allow_when_canceled:
            raise DbtRuntimeError(
                "The dbt invocation was cancelled. No further MotherDuck SQL will be executed."
            )
        # we cannot send multiple queries as a single string because the endpoint tries to
        # prepare and bind all statements before executing any.
        # e.g. if we send "create table t; insert into table t;", the insert statement
        # fails to prepare because the table doesn't exist yet.
        # we send the statements in postgres pipelines or one-by-one

        # filter-out non-executable statements, but preserve all comments
        # dbt-snowflake and dbt-redshift do drop trailing comments
        statements = []
        leading_comments = []
        for statement in sqlparse.split(sql):
            tokens = list(lexer.tokenize(statement))
            has_sql = any(
                token not in sqlparse.tokens.Whitespace
                and token not in sqlparse.tokens.Comment
                and value != ";"
                for token, value in tokens
            )
            if has_sql:
                statements.append("\n".join([*leading_comments, statement]))
                leading_comments.clear()
            else:
                comments = "".join(value for _, value in tokens if value != ";").strip()
                if not comments:
                    continue
                if statements:
                    statements[-1] += "\n" + comments
                else:
                    leading_comments.append(comments)

        if bindings is not None and len(statements) > 1:
            # duckdb accepts them, pg_endpoint doesn't
            raise DbtRuntimeError(
                "dbt-motherduck does not support multiple SQL statements with bindings "
                "in one call. Execute each statement separately with its own bindings."
            )

        if not statements:
            # if after splitting there's no executable statements, we send it to the engine.
            # alternatively, we could raise an error like other adapters do (redshift,
            # snowflake), but dbt-duckdb (and dbt-postgres) send them to the engines so
            # let's just do that to avoid thinking about edge cases of people potentially
            # producing non-executable statements on macros or hooks.
            return super().add_query(
                sql=sql,
                auto_begin=auto_begin,
                bindings=bindings,
                abridge_sql_log=abridge_sql_log,
                retryable_exceptions=retryable_exceptions,
                retry_limit=retry_limit,
            )

        connection = self.get_thread_connection()
        if (
            len(statements) > 1
            # pipeline errors cannot use dbt's per-statement retry path
            and not retryable_exceptions
            # only use pipelines if we're inside a transaction or we are opening one
            and (connection.transaction_open or auto_begin)
        ):
            if not connection.transaction_open:
                self.begin()
            return self._add_pipeline_queries(connection, statements, abridge_sql_log)

        cursor = None
        for statement in statements:
            if cursor is not None:
                cursor.close()
            connection, cursor = super().add_query(
                sql=self._without_statement_terminator(statement),
                auto_begin=auto_begin,
                bindings=bindings,
                abridge_sql_log=abridge_sql_log,
                retryable_exceptions=retryable_exceptions,
                retry_limit=retry_limit,
            )
        return connection, cursor

    @classmethod
    def get_response(cls, cursor):
        # With return_pg_command_tags=on the tag carries the affected-row count,
        # e.g. "INSERT 0 5", "UPDATE 3", "MERGE 3", "SELECT 5" (for CTAS).
        # libpq parses it, and returns None for tags without a count.
        status = cursor.statusmessage or "OK"
        return AdapterResponse(
            _message=status,
            code=status.split()[0],
            rows_affected=cursor.pgresult.command_tuples,
        )

    @classmethod
    def get_result_from_cursor(cls, cursor, limit):
        # With return_pg_command_tags=on, DML and CTAS send only the command tag, no
        # result set. Rebuild DuckDB's one-row Count result from the tag, as
        # dbt-duckdb and dbt-motherduck 0.1.0 returned it to run_query and
        # statement blocks.
        if cursor.description is None:
            rows_affected = cursor.pgresult.command_tuples
            if rows_affected is not None:
                column_names = ["Count"]
                data = cls.process_results(column_names, [(rows_affected,)])
                return table_from_data_flat(data, column_names)
        return super().get_result_from_cursor(cursor, limit)

    @contextmanager
    def exception_handler(self, sql):
        # Runs on the thread whose query failed, which owns the connection.
        try:
            yield
        except psycopg.Error as exc:
            connection = self.get_thread_connection()
            message = self._redact(str(exc), connection.credentials)
            handle = connection.handle
            self.rollback_if_open()
            # dbt logs rollback failures; never reuse a session left in an unsafe state.
            if (
                handle.closed
                or handle.info.transaction_status != psycopg.pq.TransactionStatus.IDLE
                or handle.pgconn.pipeline_status != psycopg.pq.PipelineStatus.OFF
            ):
                handle.close()
                connection.state = ConnectionState.CLOSED
            raise DbtDatabaseError(message) from None

    @classmethod
    def _rollback_handle(cls, connection):
        try:
            connection.handle.rollback()
        except Exception:
            # redact token, the traceback can include the original query error
            # as well as the rollback error with the profile credentials.
            fire_event(
                RollbackFailed(
                    conn_name=cast_to_str(connection.name),
                    exc_info=cls._redact(format_exc(), connection.credentials),
                    node_info=get_node_info(),
                )
            )

    @staticmethod
    def _redact(message, credentials):
        return redact_share_ids(redact(message, credentials.token))

    @staticmethod
    def _uninitialized_databases_needed():
        raise DbtInternalError(
            "The adapter must initialize databases_needed_callback before opening a connection. "
            "This code should never be reached. If you encounter this error, "
            "contact MotherDuck support at support@motherduck.com."
        )

    def _connect(self, credentials):
        options = CONNECTION_OPTIONS
        if credentials.session_name is not None:
            # postgres and the pg_endpoint rejects white-spaces or backslashes,
            # but duckdb clients accept them. the pg_endpoint correctly de-escapes them
            # so the session_name looks clean once it reaches the Ducklings
            session_name = re.sub(r"([\s\\])", r"\\\1", credentials.session_name)
            options += f" -c session_name={session_name}"

        def connect(password):
            return psycopg.connect(
                host=credentials.host,
                port=credentials.port,
                user="postgres",
                password=password,
                dbname=credentials.database,
                sslmode="verify-full",
                sslrootcert=credentials.resolved_sslrootcert,
                connect_timeout=credentials.connect_timeout,
                application_name=f"dbt-motherduck/{version}",
                options=options,
                # dbt's connection manager owns explicit BEGIN/COMMIT boundaries.
                autocommit=True,
            )

        if credentials.authenticator != "externalbrowser":
            return connect(credentials.token)
        client_id = credentials.oauth_client_id or OAUTH_CLIENT_ID
        token = self.browser_authenticator.get_token(client_id)
        try:
            return connect(token)
        except psycopg.OperationalError as exc:
            if not is_auth_failure(exc):
                raise
            # The saved login was revoked, expired early, or is not a valid token:
            # log in again once.
            self.browser_authenticator.invalidate(token)
            return connect(self.browser_authenticator.get_token(client_id))

    def _attach_databases(self, handle, databases):
        # Keyed by casefolded name, because database names are case-insensitive.
        targets = {
            entry.name.casefold(): entry for entry in map(AttachTarget.parse, databases)
        }
        if not targets:
            return
        logger = AdapterLogger("MotherDuck")
        with handle.cursor() as cursor:
            attached_databases = cursor.execute(
                "select alias from md_attached_databases()"
            ).fetchall()
            attached_database_names = {row[0].casefold() for row in attached_databases}
            for key in sorted(targets):
                name, target, is_share = targets[key]
                if is_share:
                    try:
                        cursor.execute(
                            pg_sql.SQL("attach if not exists {}").format(
                                pg_sql.Literal(f"md:{target}")
                            )
                        )
                    except psycopg.Error as exc:
                        raise AttachError(
                            f"Could not attach the share {name!r} from attach_databases: "
                            f"{exc}. Check its share URL and that this profile's user "
                            "has access to the share."
                        ) from None
                    logger.debug(
                        f"Attached the share {name!r} from attach_databases by its URL"
                    )
                elif key not in attached_database_names:
                    # Let ATTACH resolve databases and workspace shares and validate access.
                    try:
                        cursor.execute(
                            pg_sql.SQL("attach {}").format(
                                pg_sql.Literal(f"md:{target}")
                            )
                        )
                    except psycopg.Error as exc:
                        if "no database/share named" not in str(exc):
                            raise
                        raise AttachError(
                            f"{exc}. dbt needs {name!r} because the project or the "
                            "profile's attach_databases references it. If it is a share "
                            "that is not attached to your workspace, add its share URL "
                            f"(md:_share/{name}/<share id>) to attach_databases."
                        ) from None
                    logger.debug(f"Attached database {name!r}")
            shares = {key: entry for key, entry in targets.items() if entry.is_share}
            if shares:
                self._check_attached_shares(cursor, shares)
                self._warn_shadowed_databases(cursor, shares)

    @staticmethod
    def _check_attached_shares(cursor, shares):
        # A share must end up attached under its share name, because that is the
        # name sources use. Fail here instead of on a later catalog error.
        paths = {
            row[0].casefold(): row[1]
            for row in cursor.execute(
                "select database_name, path from duckdb_databases()"
            ).fetchall()
        }
        for key, (name, target, _) in shares.items():
            if key not in paths:
                raise AttachError(
                    f"The share {name!r} from attach_databases was attached, but no "
                    f"database named {name!r} exists in the session. Sources that use "
                    f"{name!r} as their database would not resolve."
                )
            if (paths[key] or "").casefold() != target.casefold():
                raise AttachError(
                    f"The share {name!r} from attach_databases must be attached as "
                    f"database {name!r}, but that name is already attached to "
                    f"{paths[key]!r} in this session."
                )

    def _warn_shadowed_databases(self, cursor, shares):
        # A workspace database with the name of a declared share is not what this
        # run reads. A share counts as tested only once the query worked. There is no
        # lock: connections that open together can each warn, which is harmless.
        pending = shares.keys() - self._shares_tested_for_shadowing
        if not pending:
            return
        try:
            rows = cursor.execute(
                "select alias, fully_qualified_name from md_all_databases()"
            ).fetchall()
        except psycopg.Error as exc:
            AdapterLogger("MotherDuck").debug(
                "Could not check whether attached shares shadow workspace "
                f"databases: {redact_share_ids(str(exc))}"
            )
            return
        self._shares_tested_for_shadowing.update(pending)
        for alias, fully_qualified_name in rows:
            key = (alias or "").casefold()
            if key not in pending:
                continue
            name, target, _ = shares[key]
            if (fully_qualified_name or "").casefold() == f"md:{target}".casefold():
                continue
            AdapterLogger("MotherDuck").warning(
                f"The share {name!r} from attach_databases is attached as database "
                f"{name!r} for this dbt run. Your workspace also has a database named "
                f"{alias!r} ({redact_share_ids(fully_qualified_name or '')}): this run "
                "reads the share, not that database."
            )

    def _add_pipeline_queries(self, connection, statements, abridge_sql_log):
        cursors = []
        try:
            with self.exception_handler("\n".join(statements)):
                started_timer = perf_counter()
                with connection.handle.pipeline():
                    for statement in statements:
                        fire_event(
                            ConnectionUsed(
                                conn_type=self.TYPE,
                                conn_name=cast_to_str(connection.name),
                                node_info=get_node_info(),
                            )
                        )
                        fire_event(
                            SQLQuery(
                                conn_name=cast_to_str(connection.name),
                                sql=f"{statement[:512]}..."
                                if abridge_sql_log
                                else statement,
                                node_info=get_node_info(),
                            )
                        )
                        cursor = connection.handle.cursor()
                        cursors.append(cursor)
                        cursor.execute(
                            self._without_statement_terminator(statement), prepare=False
                        )
                # the client sends/received the whole pipeline at once.
                # pg_endpoint could in principle return metadata with runtime per statement.
                elapsed = perf_counter() - started_timer
                for cursor in cursors:
                    response = self.get_response(cursor)
                    fire_event(
                        SQLQueryStatus(
                            status=str(response),
                            elapsed=elapsed,
                            node_info=get_node_info(),
                            query_id=response.query_id,
                        )
                    )
                cursor = cursors.pop()
                return connection, cursor
        finally:
            for cursor in cursors:
                cursor.close()

    @staticmethod
    def _without_statement_terminator(statement):
        # e.g `select a; --comment` => `select a --comment`
        # pg_endpoint treats comments after a terminator as a statement
        tokens = list(lexer.tokenize(statement))
        for index in range(len(tokens) - 1, -1, -1):
            token, value = tokens[index]
            if token in sqlparse.tokens.Whitespace or token in sqlparse.tokens.Comment:
                continue
            if value == ";":
                tokens[index] = (token, "")
            break
        return "".join(value for _, value in tokens)


class AttachError(Exception):
    """A database or share could not be attached to a new session."""


class AttachTarget(NamedTuple):
    """One database a session needs."""

    # Database name in the session. For a share, its share name.
    name: str
    # What follows `md:` in the ATTACH statement: the name, or a `_share/...` path.
    target: str
    # Declared as a share URL in the profile's attach_databases.
    is_share: bool

    @classmethod
    def parse(cls, target):
        share = parse_share_url(target)
        if share is None:
            return cls(target, target, False)
        return cls(*share, True)


def is_auth_failure(exc):
    return isinstance(exc, psycopg.OperationalError) and (
        exc.sqlstate == "28P01"
        or any(message in str(exc) for message in AUTH_FAILURE_MESSAGES)
    )


def _send_cancel_request(cancel_request):
    # Runs in the background, started by cancel(). The cancellation request asks
    # MotherDuck to stop the query, and it can fail or never get an answer. That is
    # fine: it only makes the query stop a bit sooner, and cancel() has already
    # ended the wait for the query's result. Errors are ignored so they don't print a
    # stack trace.
    with suppress(Exception):
        try:
            cancel_request.blocking()
        finally:
            cancel_request.finish()
