{# Adapted from dbt-duckdb commit acdab5dfc85715572bbf43fcf2b318a5ed1bfa16,
   dbt/include/duckdb/macros/adapters.sql. #}

{% macro create_table_as(temporary, relation, compiled_code, language='sql', partitioned_by=none, sorted_by=none) -%}
  {{ return(adapter.dispatch('create_table_as', 'dbt')(temporary, relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by)) }}
{%- endmacro %}

{% macro motherduck__create_table_as(temporary, relation, compiled_code, language='sql', partitioned_by=none, sorted_by=none) -%}
  {%- if language == 'sql' -%}
    {% set contract_config = config.get('contract') %}
    {% if contract_config.enforced %}
      {{ get_assert_columns_equivalent(compiled_code) }}
    {% endif %}
    {%- set sql_header = config.get('sql_header', none) -%}

    {{ sql_header if sql_header is not none }}

    create {% if temporary: -%}temporary{%- endif %} table
      {{ relation.include(database=(not temporary), schema=(not temporary)) }}
  {% if contract_config.enforced and not temporary %}
    {#-- DuckDB doesnt support constraints on temp tables --#}
    {{ get_table_columns_and_constraints() }} ;
    {% if partitioned_by %}
      {{ motherduck__alter_table_set_partitioned_by(relation, partitioned_by) }}
    {% endif %}
    {% if sorted_by %}
      {{ motherduck__alter_table_set_sorted_by(relation, sorted_by) }}
    {% endif %}
    insert into {{ relation }} {{ get_column_names() }} (
      {{ get_select_subquery(compiled_code) }}
    );
  {% else %}
    {% if partitioned_by or sorted_by %}
    as (
      select * from (
        {{ compiled_code }}
      ) as model_subq
      limit 0
    );
    {% if partitioned_by %}
    {{ motherduck__alter_table_set_partitioned_by(relation, partitioned_by) }}
    {% endif %}
    {% if sorted_by %}
    {{ motherduck__alter_table_set_sorted_by(relation, sorted_by) }}
    {% endif %}
    insert into {{ relation }}
      select * from (
        {{ compiled_code }}
      ) as model_subq;
    {% else %}
    as (
      {{ compiled_code }}
    );
    {% endif %}
  {% endif %}
  {%- elif language == 'python' -%}
    {%- set submission_error = adapter.python_submission_error(config.get('submission_method', none)) -%}
    {%- if submission_error -%}
      {% do exceptions.raise_compiler_error(submission_error) %}
    {%- endif -%}
    {{ py_write_table(temporary=temporary, relation=relation, compiled_code=compiled_code, partitioned_by=partitioned_by, sorted_by=sorted_by) }}
  {%- else -%}
      {% do exceptions.raise_compiler_error("motherduck__create_table_as macro didn't get supported language, it got %s" % language) %}
  {%- endif -%}
{% endmacro %}

{% macro py_write_table(temporary, relation, compiled_code, partitioned_by=none, sorted_by=none) -%}
{{ compiled_code }}

def materialize(df, con):
    try:
        import pyarrow
        pyarrow_available = True
    except ImportError:
        pyarrow_available = False
    finally:
        if pyarrow_available and isinstance(df, pyarrow.Table):
            # https://github.com/duckdb/duckdb/issues/6584
            import pyarrow.dataset
    tmp_name = '__dbt_python_model_df_' + '{{ relation.identifier }}'
    con.register(tmp_name, df)
    {% if partitioned_by or sorted_by %}
    con.execute('create table {{ relation }} as select * from ' + tmp_name + ' limit 0')
    {% if partitioned_by %}
    con.execute('alter table {{ relation }} set partitioned by ({{ partitioned_by }})')
    {% endif %}
    {% if sorted_by %}
    con.execute('alter table {{ relation }} set sorted by ({{ sorted_by }})')
    {% endif %}
    con.execute('insert into {{ relation }} select * from ' + tmp_name)
    {% else %}
    con.execute('create table {{ relation }} as select * from ' + tmp_name)
    {% endif %}
    con.unregister(tmp_name)
{%- endmacro %}

{% macro motherduck__create_view_as(relation, sql) -%}
  {% set contract_config = config.get('contract') %}
  {% if contract_config.enforced %}
    {{ get_assert_columns_equivalent(sql) }}
  {%- endif %}
  {%- set sql_header = config.get('sql_header', none) -%}

  {{ sql_header if sql_header is not none }}
  create view {{ relation }} as (
    {{ sql }}
  );
{% endmacro %}

{#-- The type is in the statement, and DuckLake rejects CASCADE. A materialized_view's drop
     (in materialized_view.sql) drops its triggers first, since they live on its upstreams. --#}
{% macro motherduck__drop_relation(relation) -%}
  {% call statement('drop_relation', auto_begin=False) -%}
    {{ get_drop_sql(relation) }}
  {%- endcall %}
{% endmacro %}

{% macro motherduck__drop_table(relation) -%}
  drop table if exists {{ relation }}{% if not adapter.is_ducklake(relation) %} cascade{% endif %}
{%- endmacro %}

{% macro motherduck__drop_view(relation) -%}
  drop view if exists {{ relation }}{% if not adapter.is_ducklake(relation) %} cascade{% endif %}
{%- endmacro %}

{#-- Renaming a materialized_view's table (to back it up) ends it: its triggers are named
     for the old name and write into it, so they go first (motherduck__mv_prepare_drop). --#}
{% macro motherduck__rename_relation(from_relation, to_relation) -%}
  {% set target_name = adapter.quote_as_configured(to_relation.identifier, 'identifier') %}
  {% set relation_type = to_relation.type %}
  {#-- DuckDB won't rename a table with triggers on it. The table and incremental
       materializations reload a watched table in place or detach its views before they
       rename it; a view replacing a table (dbt's view materialization) gets here. (This
       macro runs without the model's context, so it can't say what replaces it.) --#}
  {% do motherduck__mv_prepare_drop(from_relation, from_relation ~ " is replaced by another relation (dbt renames it to " ~ target_name ~ " and drops it)") %}
  {% if relation_type == 'materialized_view' %}{% set relation_type = 'table' %}{% endif %}
  {% call statement('rename_relation') -%}
    alter {{ relation_type }} {{ from_relation }} rename to {{ target_name }}
  {%- endcall %}
{% endmacro %}

{% macro get_column_names() %}
  {# loop through user_provided_columns to get column names #}
    {%- set user_provided_columns = model['columns'] -%}
    (
    {% for i in user_provided_columns %}
      {% set col = user_provided_columns[i] %}
      {{ adapter.quote(col['name']) if col.get('quote') else col['name'] }} {{ "," if not loop.last }}
    {% endfor %}
  )
{% endmacro %}

{% macro motherduck__list_schemas(database) -%}
  {% set sql %}
    select schema_name
    from duckdb_schemas()
    {% if database is not none %}
    where lower(database_name) = '{{ database | lower | replace("'", "''") }}'
    {% endif %}
  {% endset %}
  {{ return(run_query(sql)) }}
{% endmacro %}

{% macro motherduck__check_schema_exists(information_schema, schema) -%}
  {% set sql -%}
        select count(*)
        from duckdb_schemas()
        where lower(schema_name) = '{{ schema | lower | replace("'", "''") }}'
        and lower(database_name) = '{{ information_schema.database | lower | replace("'", "''") }}'
  {%- endset %}
  {{ return(run_query(sql)) }}
{% endmacro %}

{% macro motherduck__create_schema(relation) -%}
  {%- call statement('create_schema') -%}
    {% set sql %}
        select type from duckdb_databases()
        where lower(database_name)='{{ relation.database | lower | replace("'", "''") }}'
        and type != 'duckdb'
    {% endset %}
    {% set results = run_query(sql) %}
    {% if results|length == 0 %}
        create schema if not exists {{ relation.without_identifier() }}
    {% else %}
        {% set attached_type = results.columns[0].values()[0] %}
        {% if attached_type == 'sqlite' and relation.schema != 'main' %}
            {{ exceptions.raise_compiler_error(
                "Schema must be 'main' when writing to sqlite "
                ~ "instead got " ~ relation.schema
            )}}
        {% elif attached_type not in ['sqlite', 'mysql'] %}
            create schema if not exists {{ relation.without_identifier() }}
        {% endif %}
    {% endif %}
  {%- endcall -%}
{% endmacro %}

{% macro motherduck__drop_schema(relation) -%}
  {%- call statement('drop_schema') -%}
    drop schema if exists {{ relation.without_identifier() }} cascade
  {%- endcall -%}
{% endmacro %}

{% macro motherduck__list_relations_without_caching(schema_relation) %}
  {% call statement('list_relations_without_caching', fetch_result=True) -%}
    select
      database: '{{ schema_relation.database | replace("'", "''") }}',
      name: __dbt_tables.table_name,
      schema: __dbt_tables.schema_name,
      {% if adapter.mv_triggers_may_exist() -%}
      type: case when {{ motherduck__mv_is_materialized_view_sql('__dbt_tables.database_name', '__dbt_tables.schema_name', '__dbt_tables.table_name') }}
        then 'materialized_view' else 'table' end
      {%- else -%}
      type: 'table'
      {%- endif %}
    from duckdb_tables() __dbt_tables
    where lower(schema_name) = '{{ schema_relation.schema | lower | replace("'", "''") }}'
      and lower(database_name) = '{{ schema_relation.database | lower | replace("'", "''") }}'

    union all

    select
      database: '{{ schema_relation.database | replace("'", "''") }}',
      name: view_name,
      schema: schema_name,
      type: 'view'
    from duckdb_views()
    where lower(schema_name) = '{{ schema_relation.schema | lower | replace("'", "''") }}'
      and lower(database_name) = '{{ schema_relation.database | lower | replace("'", "''") }}'
  {% endcall %}
  {{ return(load_result('list_relations_without_caching').table) }}
{% endmacro %}

{% macro motherduck__get_columns_in_relation(relation) -%}
  {# DESCRIBE preserves exact type strings without a global catalog scan. #}
  {% call statement('get_columns_in_relation', fetch_result=True, auto_begin=False) %}
      select
          column_name,
          column_type as data_type,
          cast(null as bigint) as character_maximum_length,
          cast(null as bigint) as numeric_precision,
          cast(null as bigint) as numeric_scale
      from (describe {% if relation.external %}select * from {% endif %}{{ relation.render() }})
  {% endcall %}
  {% set table = load_result('get_columns_in_relation').table %}
  {{ return(sql_convert_columns_in_relation(table)) }}
{% endmacro %}

{% macro motherduck__get_partitioned_by(relation, temporary) -%}
  {%- if temporary -%}
    {{ return(none) }}
  {%- endif -%}

  {%- set raw = config.get('meta', {}).get('partitioned_by', none) -%}
  {%- if raw is none or raw == '' -%}
    {%- set raw = config.get('meta', {}).get('partition_by', none) -%}
  {%- endif -%}
  {%- if raw is none or raw == '' -%}
    {{ return(none) }}
  {%- endif -%}

  {%- set parts = normalize_string_or_list(raw, "partitioned_by/partition_by") -%}

  {%- if parts | length == 0 -%}
    {% do exceptions.raise_compiler_error("partitioned_by/partition_by must contain at least one column") %}
  {%- endif -%}

  {# Apply partitioning only on the final target relation, not staging/intermediate relations. #}
  {%- if this is defined and config.get('materialized') in ['table', 'incremental']
      and relation.identifier and this.identifier and relation.identifier != this.identifier -%}
    {{ return(none) }}
  {%- endif -%}

  {%- if not adapter.is_ducklake(relation) -%}
    {% do adapter.warn_once(
      "partitioned_by/partition_by is only supported for DuckLake relations; ignoring for "
      ~ relation
    ) %}
    {{ return(none) }}
  {%- endif -%}

  {{ return(parts | join(', ')) }}
{%- endmacro %}

{% macro motherduck__alter_table_set_partitioned_by(relation, partitioned_by) -%}
  alter table {{ relation }} set partitioned by ({{ partitioned_by }});
{%- endmacro %}

{% macro motherduck__get_sorted_by(relation, temporary) -%}
  {%- if temporary -%}
    {{ return(none) }}
  {%- endif -%}

  {%- set raw = config.get('meta', {}).get('sorted_by', none) -%}
  {%- if raw is none -%}
    {%- set raw = config.get('meta', {}).get('sort_by', none) -%}
  {%- endif -%}
  {%- if raw is none -%}
    {{ return(none) }}
  {%- endif -%}

  {%- set parts = normalize_string_or_list(raw, "sorted_by/sort_by") -%}

  {%- if parts | length == 0 -%}
    {% do exceptions.raise_compiler_error("sorted_by/sort_by must contain at least one column") %}
  {%- endif -%}

  {# Apply sorting only on the final target relation, not staging/intermediate relations. #}
  {%- if this is defined and config.get('materialized') in ['table', 'incremental']
      and relation.identifier and this.identifier and relation.identifier != this.identifier -%}
    {{ return(none) }}
  {%- endif -%}

  {%- if not adapter.is_ducklake(relation) -%}
    {% do adapter.warn_once(
      "sorted_by/sort_by is only supported for DuckLake relations; ignoring for "
      ~ relation
    ) %}
    {{ return(none) }}
  {%- endif -%}

  {%- set quoted = [] -%}
  {%- for col in parts -%}
    {%- set escaped = col | replace('"', '""') -%}
    {%- do quoted.append(adapter.quote(escaped)) -%}
  {%- endfor -%}
  {{ return(quoted | join(', ')) }}
{%- endmacro %}

{% macro motherduck__alter_table_set_sorted_by(relation, sorted_by) -%}
  alter table {{ relation }} set sorted by ({{ sorted_by }});
{%- endmacro %}

{% macro motherduck__get_incremental_default_sql(arg_dict) %}
  {% do return(get_incremental_delete_insert_sql(arg_dict)) %}
{% endmacro %}

{% macro motherduck__dispatch_temporary_relation(target_relation, batch_id='') %}
  {% set relation = target_relation.incorporate(path=adapter.get_temp_relation_path(
      target_relation, config.get('meta', {}).get('temp_schema_name', 'dbt_temp'), batch_id
  )) %}
  {{ return({'relation': relation, 'temporary': false}) }}
{% endmacro %}

{% macro motherduck__load_csv_rows(model, agate_table) %}
  {{ return(adapter.load_seed(this, agate_table, model['config'].get('quote_columns'))) }}
{% endmacro %}

{#-- A full-refresh seed drops and recreates its table, which would silently drop the
     triggers of materialized views that read it. When there are such triggers, build the
     new (empty) table beside it and let motherduck__mv_prepare_replace reload the existing
     table in place: it keeps the table and its triggers, and the rows loaded next fire
     them. --#}
{% macro motherduck__reset_csv_table(model, full_refresh, old_relation, agate_table) %}
  {% if not full_refresh or not (old_relation.is_table or old_relation.is_materialized_view) or not adapter.mv_triggers_may_exist()
        or not motherduck__get_mv_triggers_on(old_relation) %}
    {{ return(default__reset_csv_table(model, full_refresh, old_relation, agate_table)) }}
  {% endif %}

  {% set intermediate_relation = make_intermediate_relation(old_relation) %}
  {% do adapter.drop_relation(intermediate_relation) %}
  {%- set column_override = model['config'].get('column_types', {}) -%}
  {%- set quote_seed_column = model['config'].get('quote_columns', None) -%}
  {% call statement('seed_columns') -%}
    create table {{ intermediate_relation.render() }} (
      {%- for col_name in agate_table.column_names -%}
        {%- set inferred_type = adapter.convert_type(agate_table, loop.index0) -%}
        {{ adapter.quote_seed_column(col_name | string, quote_seed_column) }} {{ column_override.get(col_name, inferred_type) }}
        {%- if not loop.last -%}, {%- endif -%}
      {%- endfor -%}
    )
  {%- endcall %}
  {% set reloaded_in_place = motherduck__mv_prepare_replace(old_relation, intermediate_relation) %}
  {% do adapter.drop_relation(intermediate_relation) %}
  {% if reloaded_in_place %}
    {{ return("delete from " ~ old_relation.render()) }}
  {% endif %}
  {#-- The columns were incompatible, and the views were detached --#}
  {{ return(default__reset_csv_table(model, full_refresh, old_relation, agate_table)) }}
{% endmacro %}

{#-- dbt's seed only resets an existing *table*; a materialized_view (a table in DuckDB)
     replaced by a seed lands here, so drop it and its triggers first --#}
{% macro motherduck__create_csv_table(model, agate_table) %}
  {%- set existing = adapter.get_relation(database=this.database, schema=this.schema, identifier=this.identifier) -%}
  {%- if existing is not none and existing.is_materialized_view -%}
    {%- do motherduck__mv_prepare_drop(existing) -%}
    {%- do adapter.drop_relation(existing) -%}
  {%- endif -%}
  {{ return(default__create_csv_table(model, agate_table)) }}
{% endmacro %}

{% macro motherduck__current_timestamp() -%}
  now()
{%- endmacro %}

{% macro motherduck__snapshot_get_time() -%}
  {{ current_timestamp() }}::timestamp
{%- endmacro %}

{% macro motherduck__snapshot_string_as_time(timestamp) -%}
    {%- set result = "'" ~ timestamp ~ "'::timestamp" -%}
    {{ return(result) }}
{%- endmacro %}

{% macro motherduck__apply_grants(relation, grant_config, should_revoke=True) %}
    {#-- If grant_config is {} or None, this is a no-op --#}
    {% if grant_config %}
      {{ adapter.warn_once('Grants for relations are not supported by DuckDB') }}
    {% endif %}
{% endmacro %}

{% macro motherduck__get_create_index_sql(relation, index_dict) -%}
  {%- set index_config = adapter.parse_index(index_dict) -%}
  {%- set comma_separated_columns = ", ".join(index_config.columns) -%}
  {%- set index_name = index_config.render(relation) -%}

  create {% if index_config.unique -%}
    unique
  {%- endif %} index
  "{{ index_name }}"
  on {{ relation }}
  ({{ comma_separated_columns }});
{%- endmacro %}

{#-- The indexes on `relation`: [{'name', 'signature'}] (see MotherDuckRelation.index_signature) --#}
{% macro motherduck__existing_indexes(relation) %}
  {% call statement('get_index_signatures', fetch_result=True, auto_begin=False) %}
    SELECT index_name, is_unique, expressions
    FROM duckdb_indexes()
    WHERE lower(database_name) = lower('{{ relation.database | replace("'", "''") }}')
      AND lower(schema_name) = lower('{{ relation.schema | replace("'", "''") }}')
      AND lower(table_name) = lower('{{ relation.identifier | replace("'", "''") }}')
  {% endcall %}
  {% set indexes = [] %}
  {% for row in load_result('get_index_signatures').table %}
    {% do indexes.append({'name': row[0], 'signature': api.Relation.index_signature(row[2] or '', row[1])}) %}
  {% endfor %}
  {{ return(indexes) }}
{% endmacro %}

{#-- dbt's default, except that an index the table already has is kept rather than created
     again: a table reloaded in place (see motherduck__mv_prepare_replace) keeps its indexes. --#}
{% macro motherduck__create_indexes(relation) -%}
  {%- set _indexes = config.get('indexes', default=[]) -%}
  {%- if not _indexes -%}{{ return(none) }}{%- endif -%}
  {%- set existing = motherduck__existing_indexes(relation) | map(attribute='signature') | list -%}
  {% for _index_dict in _indexes %}
    {%- set index_config = adapter.parse_index(_index_dict) -%}
    {%- set signature = api.Relation.index_signature(index_config.columns, index_config.unique) -%}
    {#-- Each existing index matches one configured index, so a repeated one is still created --#}
    {% if signature in existing %}
      {% do existing.remove(signature) %}
    {% else %}
      {% set create_index_sql = get_create_index_sql(relation, _index_dict) %}
      {% if create_index_sql %}
        {% do run_query(create_index_sql) %}
      {% endif %}
    {% endif %}
  {% endfor %}
{%- endmacro %}

{% macro drop_indexes_on_relation(relation) -%}
  {#-- auto_begin=False on these reads so this macro can run safely after
       adapter.commit() in a materialization cleanup without opening a new
       transaction that would later get rolled back at connection release. #}
  {% call statement('get_indexes_on_relation', fetch_result=True, auto_begin=False) %}
    SELECT index_name
    FROM duckdb_indexes()
    WHERE database_name = '{{ relation.database | replace("'", "''") }}'
      AND schema_name = '{{ relation.schema | replace("'", "''") }}'
      AND table_name = '{{ relation.identifier | replace("'", "''") }}'
  {% endcall %}

  {% set results = load_result('get_indexes_on_relation').table %}
  {% for row in results %}
    {% set index_name = row[0] %}
    {% call statement('drop_index_' + loop.index|string, auto_begin=false) %}
      DROP INDEX "{{ relation.database }}"."{{ relation.schema }}"."{{ index_name }}"
    {% endcall %}
  {% endfor %}
{%- endmacro %}
