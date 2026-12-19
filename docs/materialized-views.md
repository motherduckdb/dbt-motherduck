# Materialized views

> [!WARNING]
> **Native MotherDuck databases only.** This materialization relies on DuckDB triggers. Native MotherDuck databases accept `CREATE TRIGGER` as of December 2026. DuckLake databases still reject it, so a `materialized_view` model in a DuckLake database fails at its first `CREATE TRIGGER` and rolls back; other models are unaffected.

The `materialized_view` materialization builds a table from the model's SQL, then uses DuckDB [triggers](https://duckdb.org/docs/stable/sql/statements/create_trigger) to keep it current. dbt creates `AFTER INSERT | UPDATE | DELETE ... FOR EACH STATEMENT` triggers on every table the model reads through `ref()` or `source()`, including tables reached through ephemeral models.

Every write to one of those tables refreshes the view in the same transaction. That covers `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `COPY FROM`, and dbt incremental and seed loads. A refresh that fails rolls back the write that fired it. With one writer at a time, readers never see the source and the view disagree. Within one `dbt run`, models that write upstreams of the same view run one at a time: they wait for each other, not for other models. Other concurrent writers are not safe: two transactions that write to upstreams at the same time each refresh the view from a snapshot that doesn't include the other's rows, so the view can end up with duplicate or partial rows (for example two rows for a new `refresh_key`). Later `dbt run`s don't fix that, since nothing about the view changed; `dbt run --full-refresh -s <view>` rebuilds it from the current upstream rows.

It's the same materialization as in [dbt-duckdb](https://github.com/duckdb/dbt-duckdb/pull/974). The difference is that its settings go under `config.meta`, like this adapter's other settings.

```sql
{{ config(materialized='materialized_view') }}

select customer_id, sum(amount) as total, count(*) as orders
from {{ source('shop', 'orders') }}
group by all
```

## Refresh settings

Two settings control the refresh. `refresh` sets how much a write recomputes, and `refresh_strategy` sets how the recomputed rows are applied. All four combinations work.

| Setting | Value | What it does |
| --- | --- | --- |
| `refresh` | `full` (default) | Recomputes the whole model on every write. |
| | `keyed` | Recomputes only the `refresh_key` values in the rows the write touched. Needs `refresh_key`. |
| `refresh_strategy` | `merge` | One `MERGE` trigger per event. Only rows whose values changed are written. |
| | `delete+insert` | Two triggers per event: a `DELETE`, then an `INSERT` of the recomputed rows. |
| `refresh_key` | a column or list | Columns that identify a row of the model. They must be unique in its output; dbt checks this when it builds the view. Required for `keyed`. With `full` and `merge`, it lets the refresh update changed rows instead of replacing every row. |
| `refresh_key_upstreams` | a list of upstream names | Which upstreams are keyed: a model, seed or snapshot name, or `'source_name.table_name'` for a source. Defaults to every upstream that has all the `refresh_key` columns. Use it when an upstream has a column with the same name that means something else. |

```sql
{{ config(
    materialized='materialized_view',
    meta={'refresh': 'keyed', 'refresh_key': 'customer_id'}
) }}

select customer_id, sum(amount) as total
from {{ source('shop', 'orders') }}
group by all
```

In `keyed` mode, dbt assumes that a row in an upstream table with key value _K_ only affects the view's row for _K_. An upstream table that doesn't have every `refresh_key` column, such as a lookup table joined on another column, gets full-refresh triggers instead.

`refresh_strategy` defaults to `delete+insert`. DuckDB 2.0.x fails every write to a table that carries two `MERGE` triggers for the same event, which happens with two `merge` views on one upstream. That's fixed in DuckDB 2.1, but dbt doesn't check the DuckDB version, so it always refuses to build a second `merge` view on an upstream that already has one.

## Triggers

Triggers are named `dbt_mv:<schema>:<view>:<event>:<op>:<version>`, where `op` is `merge`, or `1_delete` and `2_insert`. They're listed in `duckdb_triggers()`. `<version>` is `<definition hash>-<settings hash>`: a hash of the model SQL and its upstreams, and a hash of the refresh settings.

## How dbt runs a materialized view

dbt lists a table that carries its own `dbt_mv` triggers as a `materialized_view` relation (and as `MATERIALIZED VIEW` in the docs catalog), and runs the model with dbt's default `materialized_view` materialization, which this adapter supplies the SQL for:

- With no view yet, with `--full-refresh`, or when the relation is something else (a table, a view), dbt drops the old relation and builds the table and its triggers in one transaction.
- When the model's SQL and config haven't changed, `dbt run` doesn't touch the view. Changes to the upstream data don't wait for dbt: every write to an upstream fires the triggers, which have already brought the view's rows up to date.
- When only the `meta` settings (`refresh`, `refresh_key`, `refresh_key_upstreams`, `refresh_strategy`) or `indexes` changed, dbt keeps the table and swaps its triggers and indexes for new ones in one transaction.
- When the model SQL, its upstreams or its output columns changed (for example a `select *` over an upstream that gained a column), or some of its triggers are missing (writes made without them never reached the view), dbt rebuilds the table and its triggers.
- `on_configuration_change` (a root config, not under `meta`) works as for other materialized views: `apply` (the default) makes the changes above, `continue` warns and leaves the view as it is, and `fail` fails the model. dbt logs what changed in each case.

SQL that renders differently on every run, such as `{{ invocation_id }}`, `{{ run_started_at }}` or a timestamp var, counts as a changed definition, so dbt rebuilds the view on every run. Values computed by the query itself, like `current_date`, don't trigger rebuilds, and the view only picks up their new value when an upstream write refreshes it.

Switching the model to another materialization, or dropping it through dbt, drops its triggers too.

Each dbt invocation checks `duckdb_triggers()` once for any `dbt_mv` trigger. When there are none and the run creates none, dbt skips every other trigger lookup, so projects without materialized views don't pay for them.

To drop a view's table by hand, drop its triggers first, or use `DROP TABLE ... CASCADE`.

## Limitations

- **Upstreams:** every upstream must be a table in the same database as the view. Views, external files (including sources with an `external_location`), other databases and other `materialized_view` models (also through a `source()` that points at one's table) are rejected with an error, since triggers can't watch or reach them. For the same reason a table that a materialized view reads can't itself become a `materialized_view` until that view stops reading it.
- **`--defer` / `--favor-state`:** a view whose upstream resolves to the deferred (other environment's) table fails, since its triggers would go on that table and outlive this environment. Build the upstream in this target first. This also covers upstreams reached through ephemeral models.
- **`sql_header`** isn't supported, since the triggers run the model SQL without it.
- **Upserts into keyed upstreams:** a `keyed` refresh's triggers use `REFERENCING OLD TABLE` / `NEW TABLE`, and DuckDB doesn't support `INSERT ... ON CONFLICT DO UPDATE` or `INSERT OR REPLACE` on a table with those triggers. dbt warns when a keyed upstream has a primary key or unique constraint; upsert into it with `MERGE`, or leave it out of `refresh_key_upstreams`.
- **Database name:** the triggers name the view and its upstreams with the database name dbt used when it built them. Attaching the database under another alias makes writes to the upstreams fail until you rebuild the views with `dbt run --full-refresh` under the new name.
- **Trailing `;`:** a trailing `;` (and trailing comments) at the end of the model SQL is stripped, since the SQL is embedded in the trigger bodies.
- **Cost:** every write to an upstream pays for the refresh. A `full` refresh re-runs the whole model, so prefer `keyed`, or a plain `table`, for large or write-heavy upstreams.
- **Upstream models:** a table with triggers can't be renamed, targeted by `MERGE INTO`, or have columns dropped or retyped. This changes how dbt rebuilds upstream models:
  - Every rebuild of an upstream (a `table` model, or a `--full-refresh` of an `incremental` model or a seed) reloads the existing table in place: dbt adds any new columns, then `DELETE`s and `INSERT`s the rows in one transaction. The triggers stay and fire, so the views stay current.
  - That needs every existing column to keep its type, collation, default and nullability, and the constraints to stay the same (for a foreign key, also the table and columns it references); new columns and a new column order are fine. Otherwise, or when another table's foreign key references the upstream (the `DELETE` would fail), or when the upstream is a DuckLake table with `partitioned_by` / `sorted_by` set, dbt swaps in the new table, drops the triggers of the dependent views and warns. Those views keep their rows but stop updating until you rebuild them. A full `dbt run` does that, since they're downstream.
  - The reload keeps the table's indexes: it drops only indexes dbt created that the model no longer configures, and creates new ones before replacing the rows. A new unique index that the current rows violate (for example when the same change dedupes them) can't be built that way, so dbt swaps in the new table and detaches its views instead, as above.
  - Switching an upstream to a `view` model detaches the dependent views with a warning, as above.
  - `on_schema_change: sync_all_columns` that would drop or retype a column detaches the dependent views the same way. Adding columns keeps them attached.
  - The `merge` incremental strategy fails with an error naming the dependent views. Use `delete+insert`.
  - Dropping or replacing an upstream outside dbt (`DROP TABLE`, `CREATE OR REPLACE TABLE`) silently drops its triggers.
