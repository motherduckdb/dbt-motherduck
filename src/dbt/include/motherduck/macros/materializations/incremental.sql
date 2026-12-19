{# Adapted from dbt-duckdb commit acdab5dfc85715572bbf43fcf2b318a5ed1bfa16,
   dbt/include/duckdb/macros/materializations/incremental.sql.
   MotherDuck uses regular tables in a staging schema, with post-commit cleanup
   and a post-model hook for failures. #}
{% materialization incremental, adapter='motherduck', supported_languages=['sql', 'python'] %}
  {% set language = model['language'] %}
  {% set existing_relation = load_cached_relation(this) %}
  {% set target_relation = this.incorporate(type='table') %}
  {% set intermediate_relation = make_intermediate_relation(target_relation) %}
  {% set backup_type = existing_relation.type if existing_relation and not existing_relation.is_materialized_view else 'table' %}
  {% set backup_relation = make_backup_relation(target_relation, backup_type) %}
  {% set full_refresh_mode = should_full_refresh() or (existing_relation and (existing_relation.is_view or existing_relation.is_materialized_view)) %}
  {% set on_schema_change = incremental_validate_on_schema_change(config.get('on_schema_change'), default='ignore') %}
  {% set partitioned_by = none %}
  {% set sorted_by = none %}
  {% if existing_relation is none or full_refresh_mode %}
    {% set partitioned_by = motherduck__get_partitioned_by(target_relation, false) %}
    {% set sorted_by = motherduck__get_sorted_by(target_relation, false) %}
  {% endif %}
  {% set strategy = config.get('incremental_strategy') or 'default' %}
  {% set strategy_macro = adapter.get_incremental_strategy_macro(context, strategy) %}
  {% set grant_config = config.get('grants') %}
  {% set to_drop = [] %}

  {{ drop_relation_if_exists(load_cached_relation(intermediate_relation)) }}
  {{ drop_relation_if_exists(load_cached_relation(backup_relation)) }}
  {% set temp_relation = target_relation.incorporate(path=adapter.get_temp_relation_path(
      target_relation, config.get('meta', {}).get('temp_schema_name', 'dbt_temp'),
      adapter.batch_id_for_model(model)
  )) %}
  {% do adapter.commit() %}
  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {# Python hooks run after the Flight, in the same transaction as the publish. #}
  {% set python_hooks_pending = language == 'python' %}
  {% if not python_hooks_pending %}
    {{ run_hooks(pre_hooks, inside_transaction=True) }}
  {% endif %}

  {% set rename_intermediate = false %}
  {% if existing_relation is none %}
    {% if language == 'python' %}
      {# Publish by renaming, so a later hook failure does not leave the final table. #}
      {% set build_sql = create_table_as(false, intermediate_relation, compiled_code, 'python', partitioned_by=partitioned_by, sorted_by=sorted_by) %}
      {% set rename_intermediate = true %}
    {% else %}
      {% set build_sql = create_table_as(false, target_relation, sql, partitioned_by=partitioned_by, sorted_by=sorted_by) %}
    {% endif %}
  {% elif full_refresh_mode %}
    {% if language == 'python' %}
      {% set build_sql = create_table_as(false, intermediate_relation, compiled_code, 'python', partitioned_by=partitioned_by, sorted_by=sorted_by) %}
    {% else %}
      {% set build_sql = create_table_as(false, intermediate_relation, sql, partitioned_by=partitioned_by, sorted_by=sorted_by) %}
    {% endif %}
  {% else %}
    {% if language == 'python' %}
      {# The Flight writes the staging table. The strategy below merges it in SQL. #}
      {% call statement('pre', language='python') %}
        {{ create_table_as(false, temp_relation, compiled_code, 'python') }}
      {% endcall %}
      {{ run_hooks(pre_hooks, inside_transaction=True) }}
      {% set python_hooks_pending = false %}
    {% else %}
      {% do run_query(get_create_table_as_sql(false, temp_relation, sql)) %}
    {% endif %}
    {% do to_drop.append(temp_relation) %}
    {% do adapter.expand_target_column_types(from_relation=temp_relation, to_relation=target_relation) %}
    {% do motherduck__mv_prepare_schema_sync(on_schema_change, temp_relation, existing_relation) %}
    {% set dest_columns = process_schema_changes(on_schema_change, temp_relation, existing_relation) %}
    {% if not dest_columns %}
      {% set dest_columns = adapter.get_columns_in_relation(existing_relation) %}
    {% endif %}
    {% do motherduck__mv_check_incremental_strategy(target_relation, strategy) %}
    {% set build_sql = strategy_macro({
        'target_relation': target_relation,
        'temp_relation': temp_relation,
        'unique_key': config.get('unique_key'),
        'dest_columns': dest_columns,
        'incremental_predicates': config.get('predicates') or config.get('incremental_predicates')
    }) %}
    {% set language = 'sql' %}
  {% endif %}

  {% call statement('main', language=language) %}
    {{ build_sql }}
  {% endcall %}
  {% if python_hooks_pending %}
    {{ run_hooks(pre_hooks, inside_transaction=True) }}
  {% endif %}
  {% if rename_intermediate %}
    {{ adapter.rename_relation(intermediate_relation, target_relation) }}
  {% elif existing_relation and full_refresh_mode %}
    {#-- A table with materialized_view triggers can't be renamed; it may be reloaded in place
         instead, which keeps the table's indexes --#}
    {% if motherduck__mv_prepare_replace(existing_relation, intermediate_relation) %}
      {% do to_drop.append(intermediate_relation) %}
    {% else %}
      {% do drop_indexes_on_relation(target_relation) %}
      {% do adapter.rename_relation(target_relation, backup_relation) %}
      {% do adapter.rename_relation(intermediate_relation, target_relation) %}
      {% do to_drop.append(backup_relation) %}
    {% endif %}
  {% endif %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke(existing_relation, full_refresh_mode)) %}
  {% if existing_relation is none or existing_relation.is_view or full_refresh_mode %}
    {% do create_indexes(target_relation) %}
  {% endif %}
  {% do persist_docs(target_relation, model) %}
  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {# A Python model writes from the Flight, outside this worker's transaction. #}
  {% do adapter.commit_if_has_connection() %}
  {% for relation in to_drop %}
    {% do adapter.drop_relation(relation) %}
  {% endfor %}
  {{ run_hooks(post_hooks, inside_transaction=False) }}
  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
