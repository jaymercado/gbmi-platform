{#-
    Helpers for partition-replaced models (blueprint 7.7; week 4 plan 3.3).

    The orchestrating task decides which partitions are stale and passes them to dbt. A list
    holds partition values, for example [202611] for a model partitioned by toYYYYMM(date) or
    ['2026-11-25'] for a model partitioned by day. Two variables carry lists:

      model_partitions  a mapping from the name of a model to the list of the model. A run
                        which builds several partition-replaced models gives each model a
                        list of its own.
      partitions        one list for every model of the run. The tracer DAG passes the
                        variable.

    The entry of a model in model_partitions comes first, the variable partitions second. A
    model reads exactly the listed partitions from its input, and the materialisation replaces
    exactly the listed partitions in the mart. With a list and without a full refresh, the
    first build of a model holds the listed partitions only.

    The materialisation builds one partition with one statement: the SQL of a model computes
    the rows of a partition from the rows of the same partition of its input.
-#}

{#-
    A variable as a value of Jinja. An orchestrator may hand a list or a mapping over as a
    JSON text ("[202611]"); the text is parsed here, so that a model never iterates over the
    characters of a text. A text which is no JSON stops the build. The checks of this file
    stop a build when dbt executes a node. While dbt or a linter only reads the project, a
    value which fails a check counts as no list.
-#}
{% macro partitions__value(name, value) -%}
    {%- if value is string -%}
        {%- set parsed = fromjson(value, none) -%}
        {%- if parsed is none and execute -%}
            {% do exceptions.raise_compiler_error(
                "The variable " ~ name ~ " is a text which is no JSON: " ~ value
            ) %}
        {%- endif -%}
        {{ return(parsed) }}
    {%- endif -%}
    {{ return(value) }}
{%- endmacro %}

{#-
    The partitions which the run requests for a model, or none when the run names none.

    A model leaves model_name out: the name is the name of the model which is built. A data
    test names the model, because inside a data test the node of the run is the test.
-#}
{% macro requested_partitions(model_name=none) -%}
    {%- set name = model_name -%}
    {%- if name is none and execute -%}
        {%- set name = model.name -%}
    {%- endif -%}
    {%- set by_model = partitions__value('model_partitions', var('model_partitions', none)) -%}
    {%- if by_model is not none and by_model is not mapping -%}
        {%- if execute -%}
            {% do exceptions.raise_compiler_error(
                "The variable model_partitions is no mapping from a model name to a list of partitions"
            ) %}
        {%- endif -%}
        {%- set by_model = none -%}
    {%- endif -%}
    {%- if by_model is mapping and name is not none and name in by_model -%}
        {%- set source = 'model_partitions.' ~ name -%}
        {%- set partitions = partitions__value(source, by_model[name]) -%}
    {%- else -%}
        {%- set source = 'partitions' -%}
        {%- set partitions = partitions__value(source, var('partitions', none)) -%}
    {%- endif -%}
    {%- if partitions is not none
        and (partitions is string or partitions is mapping or partitions is not iterable) -%}
        {%- if execute -%}
            {% do exceptions.raise_compiler_error(
                "The variable " ~ source ~ " is no list of partitions: " ~ partitions
            ) %}
        {%- endif -%}
        {%- set partitions = none -%}
    {%- endif -%}
    {{ return(partitions) }}
{%- endmacro %}

{#- One partition value as a SQL literal: numbers as they are, everything else quoted. -#}
{% macro partition_literal(value) -%}
    {%- if value is number -%}
        {{ value }}
    {%- else -%}
        '{{ value | string | replace("\\", "\\\\") | replace("'", "\\'") }}'
    {%- endif -%}
{%- endmacro %}

{#-
    The values of a list as one SQL list in parentheses, for example (202610, 202611). The
    materialisation partition_replace finds the list of a run in the SQL of a model by its
    text, so every filter writes the list with this macro.
-#}
{% macro partition_list(partitions) -%}
    (
    {%- for value in partitions -%}
        {{ partition_literal(value) }}{{ ', ' if not loop.last }}
    {%- endfor -%}
    )
{%- endmacro %}

{#- A predicate that is true for rows of the given partitions. An empty list matches nothing. -#}
{% macro partition_in_filter(expression, partitions) -%}
    {%- if partitions | length == 0 -%}
        0 = 1
    {%- else -%}
        {{ expression }} in {{ partition_list(partitions) }}
    {%- endif -%}
{%- endmacro %}

{#-
    For the WHERE clause of a model or of a data test: restricts the rows to the partitions
    which the run requests for the model. Without a list, and in a full refresh, every row
    passes: the whole table is built, and a data test reads the whole table. A data test names
    the model (see requested_partitions).
-#}
{% macro requested_partitions_filter(expression, model_name=none) -%}
    {%- set partitions = requested_partitions(model_name) -%}
    {%- if partitions is not none and not should_full_refresh() -%}
        {{ partition_in_filter(expression, partitions) }}
    {%- else -%}
        1 = 1
    {%- endif -%}
{%- endmacro %}
