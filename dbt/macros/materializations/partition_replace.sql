{#-
    partition_replace: the incremental contract for large facts (blueprint 7.7; week 1 plan,
    spike SK3).

    Each run replaces exactly the partitions that were requested, whether or not the new data
    contains rows for them. A run on an existing table:

      1. Build the model into a staging table with the target's structure, one partition
         with one statement.
      2. Refuse to continue if the staging table holds rows outside the requested partitions.
      3. ALTER TABLE target REPLACE PARTITION ID ... FROM staging, for every partition that
         the staging table holds and every requested partition that exists in the target.
         A requested partition with no new rows is replaced from an empty source and ends empty.
      4. Drop the staging table.

    Step 3 is what the adapter's own insert_overwrite strategy does not do: it replaces only
    the partitions present in the new data, so a partition whose rebuild returns no rows keeps
    its old rows.

    Each REPLACE PARTITION is atomic. If the run stops before step 3, the target is unchanged
    and the staging table is left behind under a name that carries the invocation id; the next
    run uses a new name and is not affected.

    Configuration:
      partition_by          required; the table's partition expression
      partition_expression  the expression that selects partitions in a WHERE clause
                            (default: partition_by)
      partitions            the requested partition values (default: the entry of the model
                            in var('model_partitions'), then var('partitions'))
      engine, order_by, ... as for any dbt-clickhouse table

    The first build of a model takes the list too: with a list and without --full-refresh, the
    new table holds the listed partitions only, so the first run on a lake with many days is
    as bounded as every later run (week 4 plan 3.3). A first build without a list builds the
    whole table, and so does --full-refresh, which ignores the list.

    One statement builds one partition (week 4 plan 3.5, change C67): the memory of a statement
    follows one partition, and not the number of the partitions of a run. The SQL of a model
    therefore computes the rows of a partition from the rows of the same partition of its
    input. A model whose SQL does not hold the list of the run is built with one statement.
-#}
{% materialization partition_replace, adapter='clickhouse' %}

  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set partition_by = config.require('partition_by') -%}
  {%- set partition_expression = config.get('partition_expression', partition_by) -%}
  {%- set partitions = config.get('partitions', requested_partitions()) -%}
  {%- set grant_config = config.get('grants') -%}
  {%- set full_refresh_mode = (should_full_refresh() or (existing_relation is not none and existing_relation.is_view)) -%}
  {#- With a list and without --full-refresh the model returns the listed partitions only. -#}
  {%- set listed = partitions is not none and not should_full_refresh() -%}

  {%- set intermediate_relation = make_intermediate_relation(target_relation) -%}
  {%- set backup_relation_type = 'table' if existing_relation is none else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}
  {{ drop_relation_if_exists(load_cached_relation(intermediate_relation)) }}
  {{ drop_relation_if_exists(load_cached_relation(backup_relation)) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}
  {% set to_drop = [] %}

  {% if existing_relation is none %}
    {#- First build: create the table with every partition the model returns. With a list
        the model returns the listed partitions; a model which returns more is refused, and
        no table stays. -#}
    {% do partition_replace__build(target_relation, partitions if listed else none) %}
    {% if listed %}
      {% do partition_replace__refuse_rows_outside(target_relation, partition_expression, partitions) %}
    {% endif %}

  {% elif full_refresh_mode %}
    {#- Full refresh: build beside the old table and swap atomically. -#}
    {% do partition_replace__build(intermediate_relation, partitions if listed else none) %}
    {#- A view which becomes a table without --full-refresh is a first build with a list. -#}
    {% if listed %}
      {% do partition_replace__refuse_rows_outside(intermediate_relation, partition_expression, partitions) %}
    {% endif %}
    {% if existing_relation.can_exchange %}
      {% do adapter.rename_relation(intermediate_relation, backup_relation) %}
      {% do exchange_tables_atomic(backup_relation, target_relation) %}
    {% else %}
      {% do adapter.rename_relation(target_relation, backup_relation) %}
      {% do adapter.rename_relation(intermediate_relation, target_relation) %}
    {% endif %}
    {% do to_drop.append(backup_relation) %}

  {% elif partitions is none %}
    {% do exceptions.raise_compiler_error(
        "partition_replace model " ~ this ~ " needs the partitions to replace: pass the variable "
        ~ "model_partitions with an entry for the model, or the variable partitions, or use "
        ~ "--full-refresh to rebuild the whole table."
    ) %}

  {% elif partitions | length == 0 %}
    {#- Nothing is stale: leave the table as it is. -#}
    {% call statement('main') %}
        select 1
    {% endcall %}

  {% else %}
    {% do partition_replace__swap(existing_relation, partition_expression, partitions) %}
  {% endif %}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}
  {% do persist_docs(target_relation, model) %}

  {% if existing_relation is none or full_refresh_mode %}
    {% do create_indexes(target_relation) %}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {% do adapter.commit() %}

  {% for relation in to_drop %}
    {% do adapter.drop_relation(relation) %}
  {% endfor %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{%- endmaterialization %}


{% macro partition_replace__swap(existing_relation, partition_expression, partitions) %}
    {%- set staging_relation = existing_relation.incorporate(path={
        "identifier": existing_relation.identifier ~ '__dbt_new_data_' ~ invocation_id.replace('-', '_')
    }) -%}
    {%- set requested_filter = partition_in_filter(partition_expression, partitions) -%}
    {{ drop_relation_if_exists(staging_relation) }}

    {#- 1. Build the new data with the target's structure, one partition with one statement. -#}
    {% do partition_replace__build(staging_relation, partitions) %}

    {#- 2. The model must return rows of the requested partitions only; otherwise a partition
           that nobody asked for would be replaced. -#}
    {% do partition_replace__refuse_rows_outside(staging_relation, partition_expression, partitions) %}

    {#- 3. Partitions to replace: those with new data, and requested ones already in the
           target. The second set is what empties a partition whose rebuild returned no rows. -#}
    {% set partition_query %}
        select distinct partition_id
        from (
            select _partition_id as partition_id from {{ staging_relation }}
            union all
            select _partition_id as partition_id from {{ existing_relation }} where {{ requested_filter }}
        )
        order by partition_id
    {% endset %}
    {% set partition_ids = run_query(partition_query).rows | map(attribute='partition_id') | list %}

    {% if partition_ids %}
        {% do partition_replace__hold('before_swap') %}
        {% call statement('replace_partitions') %}
            alter table {{ existing_relation }}
            {%- for partition_id in partition_ids %}
                replace partition id '{{ partition_id }}' from {{ staging_relation }}
                {{- ',' if not loop.last }}
            {%- endfor %}
            {#- ClickHouse 26.6 and later refuse to replace from a source that has no parts in
                the partition unless this is set; older servers do not know the setting. -#}
            {%- if adapter.is_at_or_after_version('26.6') %}
                settings allow_replace_partition_from_empty_source = 1
            {%- endif %}
        {% endcall %}
        {% do partition_replace__hold('after_swap') %}
    {% endif %}

    {#- 4. The staging table has served its purpose. -#}
    {% do adapter.drop_relation(staging_relation) %}
{% endmacro %}


{#-
    The SQL of the model for each statement of a build. With a list of two partitions or more,
    the list in the SQL of the model gives way to a list of one partition, once for each
    partition. A build without a list, a list of one partition, and a model whose SQL does not
    hold the list give one statement: the SQL of the model as dbt compiled the SQL. A partition
    which a list names twice is built once.
-#}
{% macro partition_replace__statements(partitions) %}
    {%- if partitions is none -%}
        {{ return([sql]) }}
    {%- endif -%}
    {#- A list which names one partition twice gives one statement for the partition: two
        inserts of one partition would double its rows. -#}
    {%- set seen = [] -%}
    {%- set distinct = [] -%}
    {%- for value in partitions -%}
        {%- if (value | string) not in seen -%}
            {%- do seen.append(value | string) -%}
            {%- do distinct.append(value) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if distinct | length < 2 -%}
        {{ return([sql]) }}
    {%- endif -%}
    {%- set whole = partition_list(partitions) | string | trim -%}
    {%- if whole not in sql -%}
        {{ return([sql]) }}
    {%- endif -%}
    {%- set statements = [] -%}
    {%- for value in distinct -%}
        {%- do statements.append(sql | replace(whole, partition_list([value]) | string | trim)) -%}
    {%- endfor -%}
    {{ return(statements) }}
{% endmacro %}


{#-
    Builds a new table from the model: the empty table with the structure of the model, then
    one insert for each statement of partition_replace__statements. The last insert is the
    statement "main" of the materialisation.
-#}
{% macro partition_replace__build(relation, partitions) %}
    {%- set has_contract = config.get('contract').enforced -%}
    {%- set statements = partition_replace__statements(partitions) -%}
    {{ clickhouse__create_empty_table(False, relation, statements[0], has_contract) }}
    {% for statement_sql in statements %}
        {% call statement('main') %}
            {{ clickhouse__insert_into(relation, statement_sql, has_contract) }}
        {% endcall %}
    {% endfor %}
{% endmacro %}


{#-
    Holds a build at a named point, for drill DR2 (week 4 plan 3.3). The variable
    partition_replace_hold names the model, the point (before_swap or after_swap) and the
    seconds: {"model": "fct_news_org_mention", "point": "before_swap", "seconds": 240}. The
    hold is one query which sleeps 3 seconds for each block, the longest sleep which ClickHouse
    allows for a block. The text of the query names the model and the point: the drill finds
    the query in system.processes, kills the dbt process and ends the query. No DAG sets the
    variable, and a build without the variable never holds.
-#}
{% macro partition_replace__hold(point) %}
    {%- set hold = var('partition_replace_hold', none) -%}
    {%- if execute and hold is mapping and hold.get('model') == this.identifier and hold.get('point') == point -%}
        {%- set blocks = ((hold.get('seconds', 120) | int) + 2) // 3 -%}
        {% set hold_query %}
            select
                sleepEachRow(3) as slept,
                'gbmi partition_replace hold: {{ this.identifier }} {{ point }}' as held
            from numbers({{ blocks }})
            settings max_block_size = 1
        {% endset %}
        {% do run_query(hold_query) %}
    {%- endif -%}
{% endmacro %}


{#-
    Stops the build when a new table holds rows outside the requested partitions, and drops the
    new table first. The table is the staging table of a partition run, or the table of a
    first build with a list.
-#}
{% macro partition_replace__refuse_rows_outside(relation, partition_expression, partitions) %}
    {%- set requested_filter = partition_in_filter(partition_expression, partitions) -%}
    {% set outside_query %}
        select count() as outside from {{ relation }} where not ({{ requested_filter }})
    {% endset %}
    {% set outside = run_query(outside_query).rows[0]['outside'] %}
    {% if outside > 0 %}
        {% do adapter.drop_relation(relation) %}
        {% do exceptions.raise_compiler_error(
            "partition_replace model " ~ this ~ " returned " ~ outside ~ " rows outside the requested "
            ~ "partitions " ~ partitions ~ ". Restrict its input with requested_partitions_filter()."
        ) %}
    {% endif %}
{% endmacro %}
