# Adapted from dbt-duckdb commit acdab5dfc85715572bbf43fcf2b318a5ed1bfa16,
# dbt/adapters/duckdb/relation.py and utils.py (source configuration).
from dataclasses import dataclass
from string import Template
from typing import Any

from dbt.adapters.base.relation import BaseRelation
from dbt.exceptions import ParsingError
from dbt_common.exceptions import DbtRuntimeError

from .relation_configs import (
    MaterializedViewTrigger,
    MotherDuckMaterializedViewSettings,
    column_collations,
    index_signature,
    strip_trailing_semicolons,
)


@dataclass(frozen=True, eq=False, repr=False)
class MotherDuckRelation(BaseRelation):
    require_alias: bool = False
    external: str | None = None

    @classmethod
    def create_from(cls, quoting, relation_config, **kwargs):
        config = relation_config.config
        # dbt constructs relation names after merging model configs during parsing.
        if config is not None and relation_config.resource_type in (
            "model",
            "snapshot",
        ):
            misplaced = [
                key
                for key in (
                    "parameters",
                    "merge_update_condition",
                    "merge_insert_condition",
                    "merge_on_using_columns",
                    "merge_update_set_expressions",
                    "merge_clauses",
                    "partitioned_by",
                    "partition_by",
                    "sorted_by",
                    "sort_by",
                )
                if key in config
            ]
            if config.get("materialized") == "materialized_view":
                misplaced += [
                    key
                    for key in (
                        "refresh",
                        "refresh_key",
                        "refresh_key_upstreams",
                        "refresh_strategy",
                    )
                    if key in config
                ]
            if misplaced:
                raise ParsingError(
                    "These configuration options must be set under config.meta in dbt-motherduck: "
                    + ", ".join(misplaced),
                    node=relation_config,
                )
        meta = (config.get("meta") or {}) if config is not None else {}
        source_meta = getattr(relation_config, "meta", None) or {}
        if "plugin" in meta or "plugin" in source_meta:
            raise DbtRuntimeError("Local plugins are not supported by dbt-motherduck")
        if relation_config.resource_type == "source":
            extra = config.extra if config is not None else {}
            options = {**source_meta, **meta, **extra}
            if "plugin" in options:
                raise DbtRuntimeError(
                    "Local plugins are not supported by dbt-motherduck"
                )
            if "external_location" in options:
                location = options["external_location"]
                values = {
                    "name": relation_config.name,
                    "identifier": relation_config.identifier,
                    "schema": relation_config.schema,
                    "database": relation_config.database,
                    "tags": relation_config.tags or [],
                    **options,
                }
                formatter = options.get("formatter", "newstyle")
                if formatter == "newstyle":
                    location = location.format_map(values)
                elif formatter == "oldstyle":
                    location = location % values
                elif formatter == "template":
                    location = Template(location).substitute(values)
                else:
                    raise DbtRuntimeError(
                        f"Formatter {formatter} not recognized. Must be one of "
                        "'newstyle', 'oldstyle', or 'template'."
                    )
                if "(" not in location and not location.startswith("'"):
                    location = f"'{location}'"
                kwargs["external"] = location
        return super().create_from(quoting, relation_config, **kwargs)

    @classmethod
    def materialized_view_settings(
        cls,
        refresh: Any = None,
        refresh_key: Any = None,
        refresh_strategy: Any = None,
        refresh_key_upstreams: Any = None,
        indexes: Any = None,
    ) -> MotherDuckMaterializedViewSettings:
        return MotherDuckMaterializedViewSettings.parse(
            refresh=refresh,
            refresh_key=refresh_key,
            refresh_strategy=refresh_strategy,
            refresh_key_upstreams=refresh_key_upstreams,
            indexes=indexes,
        )

    @classmethod
    def column_collations(cls, create_sql: str | None) -> dict[str, str]:
        return column_collations(create_sql)

    @classmethod
    def index_signature(cls, columns: Any, unique: Any) -> str:
        return index_signature(columns, unique)

    @classmethod
    def strip_mv_sql(cls, sql: str) -> str:
        return strip_trailing_semicolons(sql)

    @classmethod
    def parse_mv_trigger_name(cls, trigger_name: str) -> MaterializedViewTrigger | None:
        return MaterializedViewTrigger.parse(trigger_name)

    def render(self):
        return self.external if self.external else super().render()
