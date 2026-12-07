# Materialized views

> [!WARNING]
> **Not usable on MotherDuck yet.** This materialization relies on DuckDB triggers. MotherDuck runs DuckDB 2.0.1, which has `CREATE TRIGGER`, but MotherDuck still rejects it with `Triggers are not yet supported in MotherDuck databases`, for both native and DuckLake databases. Until MotherDuck enables triggers, building a `materialized_view` model fails at the first `CREATE TRIGGER`, and nothing else changes for other models.

The `materialized_view` materialization builds a table from the model's SQL, then uses DuckDB [triggers](https://duckdb.org/docs/stable/sql/statements/create_trigger) to keep it current. dbt creates `AFTER INSERT | UPDATE | DELETE ... FOR EACH STATEMENT` triggers on every table the model reads through `ref()` or `source()`, including tables reached through ephemeral models.

Every write to one of those tables refreshes the view in the same transaction. That covers `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `COPY FROM`, and dbt incremental and seed loads. Readers never see the source and the view disagree, and a refresh that fails rolls back the write that fired it.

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

`refresh_strategy` defaults to `merge` on DuckDB 2.1 and later, and to `delete+insert` on 2.0.x. DuckDB 2.0.x fails every write to a table that carries two `MERGE` triggers for the same event, which happens with two `merge` views on one upstream. On 2.0.x, dbt refuses to build a second `merge` view on an upstream that already has one.

## Triggers

Triggers are named `dbt_mv:<schema>:<view>:<event>:<op>`, where `op` is `merge`, or `1_delete` and `2_insert`. They're listed in `duckdb_triggers()`. Rebuilding the view drops and recreates them together with the table in one transaction, so changing a refresh setting only needs a rebuild.

To drop a view's table by hand, drop its triggers first, or use `DROP TABLE ... CASCADE`.

## Limitations

- **Upstreams:** every upstream must be a table in the same database as the view. Views, external files, other databases and other `materialized_view` models are rejected with an error, since triggers can't watch or reach them.
- **Cost:** every write to an upstream pays for the refresh. A `full` refresh re-runs the whole model, so prefer `keyed`, or a plain `table`, for large or write-heavy upstreams.
- **Upstream models:** a table with triggers can't be renamed, targeted by `MERGE INTO`, or have columns dropped or retyped. This changes how dbt rebuilds upstream models:
  - Every rebuild of an upstream (a `table` model, or a `--full-refresh` of an `incremental` model or a seed) reloads the existing table in place: dbt adds any new columns, then `DELETE`s and `INSERT`s the rows in one transaction. The triggers stay and fire, so the views stay current.
  - That needs every existing column to keep its type, default and nullability, and the constraints to stay the same; new columns and a new column order are fine. Otherwise, or when the upstream is a DuckLake table with `partitioned_by` / `sorted_by` set, dbt swaps in the new table, drops the triggers of the dependent views and warns. Those views keep their rows but stop updating until you rebuild them. A full `dbt run` does that, since they're downstream.
  - `on_schema_change: sync_all_columns` that would drop or retype a column detaches the dependent views the same way. Adding columns keeps them attached.
  - The `merge` incremental strategy fails with an error naming the dependent views. Use `delete+insert`.
  - Dropping or replacing an upstream outside dbt (`DROP TABLE`, `CREATE OR REPLACE TABLE`) silently drops its triggers.
