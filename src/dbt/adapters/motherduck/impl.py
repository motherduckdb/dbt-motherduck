# SQL helpers and staging hooks adapted from dbt-duckdb commit
# acdab5dfc85715572bbf43fcf2b318a5ed1bfa16, dbt/adapters/duckdb/impl.py.
import dataclasses
from collections import defaultdict
from datetime import date
from threading import Lock, RLock
from uuid import uuid4

from dbt.adapters.base.impl import ConstraintSupport
from dbt.adapters.base.meta import available
from dbt.adapters.capability import (
    Capability,
    CapabilityDict,
    CapabilitySupport,
    Support,
)
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.sql import SQLAdapter
from dbt_common.contracts.constraints import (
    ColumnLevelConstraint,
    ConstraintType,
    ModelLevelConstraint,
)
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError
from sqlparse import lexer

from dbt.adapters.motherduck.column import MotherDuckColumn
from dbt.adapters.motherduck.config import MotherDuckConfig, MotherDuckIndexConfig
from dbt.adapters.motherduck.connections import MotherDuckConnectionManager
from dbt.adapters.motherduck.credentials import FlightConfig
from dbt.adapters.motherduck.flights import (
    FLIGHT_NAME_KEY,
    FlightRunner,
    FlightSqlCursor,
    is_flight_submission,
    unsupported_submission_message,
)
from dbt.adapters.motherduck.relation import MotherDuckRelation
from dbt.adapters.motherduck.relation_configs import MaterializedViewTrigger


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


@dataclasses.dataclass
class _ModelHookContext:
    """What pre_model_hook set up, for post_model_hook to clean up: the staging table of an
    incremental model or snapshot, and the materialized view writer locks it holds."""

    staging: MotherDuckRelation | None = None
    mv_writer_locks: list = dataclasses.field(default_factory=list)


class MotherDuckAdapter(SQLAdapter):
    ConnectionManager = MotherDuckConnectionManager
    Column = MotherDuckColumn
    Relation = MotherDuckRelation
    AdapterSpecificConfigs = MotherDuckConfig

    CONSTRAINT_SUPPORT = dict.fromkeys(
        (
            ConstraintType.check,
            ConstraintType.not_null,
            ConstraintType.unique,
            ConstraintType.primary_key,
            ConstraintType.foreign_key,
        ),
        ConstraintSupport.ENFORCED,
    )

    _capabilities = CapabilityDict(
        {
            Capability.MicrobatchConcurrency: CapabilitySupport(support=Support.Full),
            Capability.SchemaMetadataByRelations: CapabilitySupport(
                support=Support.Full
            ),
        }
    )

    def __init__(self, config, mp_context):
        super().__init__(config, mp_context)
        # the ConnectionManager uses this callback to ask for a list of databases to attach
        self.connections.databases_needed_callback = self._get_databases_needed
        self._ducklake_cache: dict[str, bool] = {}
        self._ducklake_cache_lock = Lock()
        self._warnings = set()
        self._temp_relation_ids = defaultdict(lambda: uuid4().hex)
        # DuckDB / MotherDuck can run into write-write conflicts when running concurrent `create
        # schema if not exist`. this lock synchronizes adapter-wide creation of the schemas where
        # incremental models and snapshots build their staging tables.
        self._temp_relations_lock = Lock()
        self._flight_runner: FlightRunner | None = None
        self._flight_runner_lock = Lock()
        # Looked up once per run, see mv_triggers_may_exist
        self._supports_triggers: bool | None = None
        self._mv_triggers_exist: bool | None = None
        self._mv_trigger_state_lock = RLock()
        # upstream relation -> (merge materialized_view, its node id, its database, its
        # trigger prefix), see claim_mv_merge_upstreams
        self._mv_merge_claims: dict[str, tuple[str, str, str, str]] = {}
        self._mv_merge_claims_lock = Lock()
        # materialized view trigger prefix -> lock, see _acquire_mv_writer_locks
        self._mv_writer_locks: dict[str, Lock] = {}
        self._mv_writer_locks_lock = Lock()

    @classmethod
    def date_function(cls):
        return "now()"

    def valid_incremental_strategies(self):
        return ["append", "delete+insert", "merge", "microbatch"]

    def pre_model_hook(self, config):
        model = getattr(config, "model", None)
        if model is None:
            return None
        mv_writer_locks = self._acquire_mv_writer_locks(model)
        try:
            staging = self._prepare_staging(model)
        except BaseException:
            self._release_locks(mv_writer_locks)
            raise
        return _ModelHookContext(staging=staging, mv_writer_locks=mv_writer_locks)

    def _prepare_staging(self, model):
        if model.get_materialization() not in ("incremental", "snapshot"):
            return None
        relation = self.Relation.create(
            database=model.database,
            schema=model.schema,
            identifier=model.alias,
            type="table",
        )
        path = self.get_temp_relation_path(
            relation,
            model.config.meta.get("temp_schema_name", "dbt_temp"),
            self.batch_id_for_model(model),
        )
        staging = relation.incorporate(path=path)
        # Concurrent CREATE SCHEMA transactions conflict even with IF NOT EXISTS.
        with self._temp_relations_lock:
            self.commit_if_has_connection()
            self.create_schema(staging)
        self.drop_relation(staging)
        # Prepare before model hooks, so staging setup cannot commit their writes.
        self.commit_if_has_connection()
        return staging

    def post_model_hook(self, config, context):
        try:
            self._drop_staging(context.staging if context is not None else None)
        finally:
            model = getattr(config, "model", None)
            if model is not None:
                self._release_mv_merge_claims(getattr(model, "unique_id", ""))
            if context is not None:
                self._release_locks(context.mv_writer_locks)

    def _drop_staging(self, staging):
        if staging is not None and not self.connections.invocation_canceled.is_set():  # pyright: ignore[reportAttributeAccessIssue]
            try:
                # A Jinja failure can leave the model transaction open.
                self.connections.rollback_if_open()
                # Broken sessions need reconnecting before cleanup.
                self.connections.open(self.connections.get_thread_connection())
                self.drop_relation(staging)
            except DbtDatabaseError as exc:
                # dbt calls this hook from finally; preserve the materialization's outcome.
                AdapterLogger("MotherDuck").warning(
                    f"Could not clean up temporary table {staging}: {exc}. "
                )

    @staticmethod
    def _release_locks(locks):
        for lock in reversed(locks):
            lock.release()

    @available
    def commit_if_has_connection(self):
        # Jinja only sees @available methods. Incremental calls this because a
        # Python Flight never opens a worker transaction to commit.
        connection = self.connections.get_if_exists()
        if connection is not None and not connection.transaction_open:
            return
        self.connections.commit_if_has_connection()

    @available
    def get_temp_relation_path(
        self, relation, temp_schema_name="dbt_temp", batch_id=""
    ):
        if not isinstance(temp_schema_name, str) or not temp_schema_name.strip():
            raise DbtRuntimeError("meta.temp_schema_name must be a non-empty string")
        key = (relation.database, relation.schema, relation.identifier)
        return {
            "database": relation.database,
            "schema": temp_schema_name,
            "identifier": f"{relation.identifier}__{self._temp_relation_ids[key]}"
            + (f"__{batch_id}" if batch_id else ""),
        }

    @available
    def batch_id_for_model(self, model):
        batch = (
            model.get("batch")
            if isinstance(model, dict)
            else getattr(model, "batch", None)
        )
        if not batch:
            return ""
        start = (
            batch.get("event_time_start")
            if isinstance(batch, dict)
            else batch.event_time_start
        )
        return (
            str(start)
            .replace("-", "")
            .replace(":", "")
            .replace(" ", "_")
            .replace("+", "_")
            if start
            else ""
        )

    @available
    def is_ducklake(self, relation):
        if not relation or not relation.database:
            raise DbtRuntimeError(
                "MotherDuck cannot determine whether a relation uses DuckLake "
                "without a database. Pass database=... when creating the relation."
            )

        key = relation.database.lower()
        with self._ducklake_cache_lock:
            if key in self._ducklake_cache:
                return self._ducklake_cache[key]
            database = relation.database.replace("'", "''")
            _, table = self.execute(
                "SELECT is_ducklake FROM md_attached_databases() "
                f"WHERE lower(alias) = lower('{database}')",
                fetch=True,
            )
            # if it doesn't exist / it's not attached yet don't cache type
            if not table.rows:
                return False
            is_ducklake = bool(table.rows[0][0])
            self._ducklake_cache[key] = is_ducklake
            return is_ducklake

    def get_columns_in_relation(self, relation):
        # calls describe, which raises if relation is missing
        # returning an empty list is just what the adapters do for legacy reasons
        # https://github.com/duckdb/dbt-duckdb/pull/763
        try:
            return super().get_columns_in_relation(relation)
        except DbtRuntimeError as exc:
            if "does not exist" in str(exc).lower():
                return []
            raise

    @available.parse(lambda *a, **k: [])
    def get_column_schema_from_query(self, sql: str) -> list[MotherDuckColumn]:
        """Get a list of the column names and data types from the given sql.

        :param str sql: The sql to execute.
        :return: List[MotherDuckColumn]
        """
        # Taking advantage of yet another amazing DuckDB SQL feature right here: the
        # ability to DESCRIBE a query instead of a relation
        describe_sql = f"DESCRIBE ({sql})"
        _, table = self.execute(describe_sql, fetch=True)
        return [MotherDuckColumn(column=row[0], dtype=row[1]) for row in table.rows]

    def expand_column_types(self, goal, current):
        # DuckDB VARCHAR has no length constraint; avoid redundant metadata queries.
        return

    @available
    def load_seed(self, relation, table, quote_columns):
        columns = ", ".join(
            self.quote_seed_column(name, quote_columns) for name in table.column_names
        )
        prefix = f"INSERT INTO {relation} ({columns}) VALUES ".replace("%", "%%")
        row_sql = "(" + ", ".join(["%s"] * len(table.column_names)) + ")"
        # The PostgreSQL protocol permits at most 65535 bound parameters.
        batch_size = min(500, 65535 // len(table.column_names))
        first_sql = ""
        for start in range(0, len(table.rows), batch_size):
            rows = table.rows[start : start + batch_size]
            sql = prefix + ", ".join([row_sql] * len(rows))
            # pg_endpoint cannot bind Python date/datetime values to an existing VARCHAR.
            # Their strings also cast correctly into DATE, TIMESTAMP, and TIMESTAMPTZ.
            bindings = [
                str(value) if isinstance(value, date) else value
                for row in rows
                for value in row
            ]
            _, cursor = self.connections.add_query(
                sql, bindings=bindings, abridge_sql_log=True
            )
            cursor.close()
            if not first_sql:
                first_sql = sql
        return first_sql

    @classmethod
    def render_column_constraint(cls, constraint: ColumnLevelConstraint) -> str | None:
        """Render the given constraint as DDL text. Should be overriden by adapters which need custom constraint
        rendering."""
        if constraint.type == ConstraintType.foreign_key:
            if constraint.to and constraint.to_columns:
                constraint_to = cls._constraint_target_without_database(constraint.to)
                return (
                    f"references {constraint_to} ({', '.join(constraint.to_columns)})"
                )
            else:
                return f"references {constraint.expression}"
        else:
            return super().render_column_constraint(constraint)

    @classmethod
    def render_model_constraint(cls, constraint: ModelLevelConstraint) -> str | None:
        if (
            constraint.type == ConstraintType.foreign_key
            and constraint.to
            and constraint.to_columns
        ):
            constraint_prefix = (
                f"constraint {constraint.name} " if constraint.name else ""
            )
            column_list = ", ".join(constraint.columns)
            constraint_to = cls._constraint_target_without_database(constraint.to)
            return (
                f"{constraint_prefix}foreign key ({column_list}) references "
                f"{constraint_to} ({', '.join(constraint.to_columns)})"
            )
        return super().render_model_constraint(constraint)

    @staticmethod
    def _constraint_target_without_database(constraint_to: str) -> str:
        # DuckDB does not accept a catalog-qualified foreign key target, even when
        # the target is in the current catalog.
        tokens = list(lexer.tokenize(constraint_to))
        # Quoted identifiers can contain dots that are not namespace separators.
        separators = [i for i, (_, value) in enumerate(tokens) if value == "."]
        if len(separators) > 1:
            return "".join(value for _, value in tokens[separators[0] + 1 :]).lstrip()
        return constraint_to

    @available
    def parse_index(self, raw_index):
        return MotherDuckIndexConfig.parse(raw_index)

    @available
    def python_submission_error(self, submission_method):
        # Empty when the model should run. Omitting submission_method means flight.
        if is_flight_submission(submission_method):
            return ""
        return unsupported_submission_message(str(submission_method))

    def submit_python_job(
        self, parsed_model: dict, compiled_code: str
    ) -> AdapterResponse:
        method = (parsed_model.get("config") or {}).get("submission_method")
        if not is_flight_submission(method):
            raise DbtRuntimeError(unsupported_submission_message(str(method)))
        # Inside-transaction hooks run after this returns, in the rename or
        # merge transaction. Nothing of the user's is open while the Flight runs.
        return self._get_flight_runner().submit(
            FlightSqlCursor(self.connections),
            self._with_flight_name(parsed_model),
            compiled_code,
            databases=list(self._get_databases_needed()),
        )

    def _get_flight_runner(self) -> FlightRunner:
        with self._flight_runner_lock:
            if self._flight_runner is None:
                credentials = self.config.credentials
                self._flight_runner = FlightRunner(
                    credentials.flights or FlightConfig(),
                    settings=credentials.settings,
                    canceled=self.connections.invocation_canceled.is_set,
                )
            return self._flight_runner

    def _with_flight_name(self, parsed_model: dict) -> dict:
        name = self.execute_macro(
            "flight_name",
            kwargs={
                "parsed_model": {
                    "package_name": parsed_model.get("package_name"),
                    "database": parsed_model.get("database"),
                    "schema": parsed_model.get("schema"),
                    "alias": parsed_model.get("alias"),
                    "name": parsed_model.get("name"),
                }
            },
        )
        return {**parsed_model, FLIGHT_NAME_KEY: name}

    @available
    def supports_triggers(self) -> bool:
        """Whether the server's DuckDB has triggers, which arrived in DuckDB 2.0 together with
        duckdb_triggers(). Looks the function up rather than calling it, since a failed query
        would abort the caller's transaction."""
        with self._mv_trigger_state_lock:
            if self._supports_triggers is None:
                _, table = self.execute(
                    "SELECT count(*) FROM duckdb_functions() "
                    "WHERE function_name = 'duckdb_triggers'",
                    fetch=True,
                )
                self._supports_triggers = bool(table.rows and table.rows[0][0])
            return self._supports_triggers

    @available
    def mv_triggers_may_exist(self) -> bool:
        """Whether any materialized_view trigger can exist in this run: one existed when the
        run first asked, or the run has since created one. Projects without materialized
        views then skip every duckdb_triggers() lookup."""
        with self._mv_trigger_state_lock:
            if self._mv_triggers_exist is None:
                if not self.supports_triggers():
                    self._mv_triggers_exist = False
                else:
                    # Also matches the pre-release dbt_mv__ names. duckdb_triggers() walks
                    # every attached database, so this runs once rather than per relation.
                    _, table = self.execute(
                        "SELECT 1 FROM duckdb_triggers() "
                        "WHERE starts_with(trigger_name, 'dbt_mv') LIMIT 1",
                        fetch=True,
                    )
                    self._mv_triggers_exist = bool(table.rows)
            return self._mv_triggers_exist

    @available
    def note_mv_triggers_created(self) -> str:
        """Called while rendering CREATE TRIGGER, before it runs, so later lookups in this run
        query duckdb_triggers() again."""
        with self._mv_trigger_state_lock:
            self._mv_triggers_exist = True
        return ""

    @available
    def claim_mv_merge_upstreams(
        self,
        upstreams: list[str],
        materialized_view: str,
        node_id: str = "",
        database: str = "",
        trigger_prefix: str = "",
    ) -> list[str] | None:
        """Claim all of a merge view's upstreams for its MERGE triggers in this run, or none
        of them: returns [upstream, holder] for the first one another view holds, else None.

        DuckDB 2.0.x fails every write to a table with two MERGE triggers for the same event,
        and dbt doesn't detect the version, so one table carries MERGE triggers from only one
        materialized view. Views built concurrently can't see each other's uncommitted
        triggers, so the threads of one dbt invocation coordinate here instead. Claiming all
        upstreams at once means two views over the same upstreams in another order can't each
        take one and both be refused. When the claiming model finishes, the claim is kept if
        the view's MERGE triggers were committed, else released (see
        _release_mv_merge_claims).
        """
        with self._mv_merge_claims_lock:
            for upstream in sorted(upstreams):
                holder = self._mv_merge_claims.get(upstream)
                if holder and holder[0] != materialized_view:
                    return [upstream, holder[0]]
            for upstream in upstreams:
                self._mv_merge_claims[upstream] = (
                    materialized_view,
                    node_id,
                    database,
                    trigger_prefix,
                )
        return None

    def _release_mv_merge_claims(self, node_id: str) -> None:
        """Release the model's claims if it failed, keep them if its MERGE triggers were
        committed. A view built later in the run can have a transaction snapshot from before
        that commit, so its catalog check would miss these triggers; the claim still refuses
        it."""
        with self._mv_merge_claims_lock:
            held = [(u, c) for u, c in self._mv_merge_claims.items() if c[1] == node_id]
        if not held:
            return
        _, _, database, prefix = held[0][1]
        if prefix and self._mv_merge_triggers_committed(database, prefix):
            return
        with self._mv_merge_claims_lock:
            for upstream, claim in held:
                if self._mv_merge_claims.get(upstream) == claim:
                    del self._mv_merge_claims[upstream]

    def _mv_merge_triggers_committed(self, database: str, prefix: str) -> bool:
        """Whether the view with this trigger prefix has committed MERGE triggers. Runs after
        the model: a transaction still open then means the model failed before its commit
        (its own uncommitted triggers would show), and a failed query means the same."""
        connection = self.connections.get_if_exists()
        if connection is None or connection.transaction_open:
            return False
        try:
            _, table = self.execute(
                "SELECT trigger_name FROM duckdb_triggers() "
                f"WHERE lower(database_name) = lower({_sql_string(database)}) "
                f"AND starts_with(lower(trigger_name), lower({_sql_string(prefix)}))",
                fetch=True,
            )
        except Exception:
            return False
        for (name,) in table.rows:
            trigger = MaterializedViewTrigger.parse(name)
            if trigger and trigger.op == "merge":
                return True
        return False

    def _watching_mv_prefixes(self, model) -> list[str]:
        """The trigger prefixes ('dbt_mv:<schema>:<view>:') of the materialized views whose
        triggers are on this model's table."""
        database = getattr(model, "database", None)
        schema = getattr(model, "schema", None)
        identifier = getattr(model, "alias", None) or getattr(model, "name", None)
        if not (database and schema and identifier):
            return []
        if not self.mv_triggers_may_exist():
            return []
        _, table = self.execute(
            "SELECT DISTINCT trigger_name FROM duckdb_triggers() "
            f"WHERE lower(database_name) = lower({_sql_string(database)}) "
            f"AND lower(schema_name) = lower({_sql_string(schema)}) "
            f"AND lower(table_name) = lower({_sql_string(identifier)}) "
            "AND starts_with(trigger_name, 'dbt_mv:')",
            fetch=True,
        )
        prefixes = set()
        for (name,) in table.rows:
            trigger = MaterializedViewTrigger.parse(name)
            if trigger:
                prefixes.add(trigger.prefix.lower())
        return sorted(prefixes)

    def _acquire_mv_writer_locks(self, model) -> list[Lock]:
        """A write to a table that materialized views watch rewrites those views' rows in the
        same transaction, so two models writing upstreams of one view in parallel conflict
        ("Conflict on tuple deletion"). Take a lock per watching view, in sorted order so two
        models never wait on each other. Released by post_model_hook."""
        if getattr(model, "resource_type", None) in ("test", "unit_test"):
            return []
        prefixes = self._watching_mv_prefixes(model)
        with self._mv_writer_locks_lock:
            locks = [self._mv_writer_locks.setdefault(p, Lock()) for p in prefixes]
        acquired: list[Lock] = []
        try:
            for lock in locks:
                lock.acquire()
                acquired.append(lock)
        except BaseException:
            self._release_locks(acquired)
            raise
        return acquired

    @available
    def ensure_transaction(self) -> str:
        """Open a transaction on this thread's connection if none is open, so a reload in
        place or a trigger swap rolls back as a whole if it fails, even where nothing else
        has opened one (a Python model's Flight runs outside the worker's transaction). The
        materialization's commit closes it."""
        connection = self.connections.get_thread_connection()
        if not connection.transaction_open:
            self.connections.begin()
        return ""

    @available
    def deferral_args(self) -> dict[str, bool]:
        """--defer and --favor-state, which Jinja's `flags` doesn't expose. A materialized
        view mirrors ref()'s deferral for upstreams it reaches through ephemeral models."""
        args = getattr(self.config, "args", None)
        return {
            "defer": bool(getattr(args, "defer", False)),
            "favor_state": bool(getattr(args, "favor_state", False)),
        }

    @available
    def require_triggers(self, feature: str) -> None:
        if not self.supports_triggers():
            raise DbtRuntimeError(
                f"{feature} requires DuckDB 2.0 or later, which added CREATE TRIGGER. "
                "This MotherDuck server's DuckDB has no duckdb_triggers()."
            )

    @available
    def warn_once(self, msg):
        if msg not in self._warnings:
            self._warnings.add(msg)
            AdapterLogger("MotherDuck").warning(msg)

    def _get_databases_needed(self):
        credentials = self.config.credentials
        databases = {
            name.casefold(): name
            for name in (credentials.database, *credentials.attach_databases)
        }
        manifest = self.get_macro_resolver()
        for collection in ("nodes", "sources", "functions"):
            for node in getattr(manifest, collection, {}).values():
                if getattr(node, "is_ephemeral", False):
                    continue
                if collection == "nodes" and not node.is_relational:
                    continue
                if collection == "sources":
                    relation = self.Relation.create_from(self.config, node)
                    if relation.external:
                        continue
                if node.database:
                    databases.setdefault(node.database.casefold(), node.database)
                for field in ("defer_relation", "defer_function"):
                    deferred = getattr(node, field, None)
                    if deferred is not None and deferred.database:
                        databases.setdefault(
                            deferred.database.casefold(), deferred.database
                        )
        return tuple(databases[key] for key in sorted(databases))
