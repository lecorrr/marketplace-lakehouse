{# The history has every version of every row with four times: since when and until when it was so,
   and since when the lake has known the version and its end. See ARCHITECTURE.md. #}

{# The rows as they are at their source, as far as is known now. #}
{% macro present(table) -%}
    select * from {{ source('history', table) }} where _valid_to is null
{%- endmacro %}


{# Each version that the lake ever took for the present one, and since when and until when it did. #}
{% macro known(table) -%}
    select *, _known_from as known_from, coalesce(_end_known_from, {{ never() }}) as known_to
    from {{ source('history', table) }}
    where _end_known_from is null or _end_known_from > _known_from
{%- endmacro %}


{# Turns rows that were known from `known_from` to `known_to` into steps: each measure goes up when
   a row became known, and down again when something else took its place. The steps of a day up to
   some moment add up to what was known of that day at that moment. #}
{% macro steps(rows, day, measures, columns=[], where='true') -%}
    select
        {%- for column in columns %}
        {{ column }},
        {%- endfor %}
        {{ day }} as day,
        case when step.up = 1 then known_from else known_to end as known_at
        {%- for name, value in measures.items() %},
        step.up * {{ value }} as {{ name }}
        {%- endfor %}
    from {{ rows }}
    cross join (select 1 as up union all select -1) as step
    where {{ where }} and (step.up = 1 or known_to < {{ never() }})
{%- endmacro %}


{# The configuration of a table that only grows. What was known at some moment never changes, so a
   run adds what has become known since the last one. The last moment itself is taken again: another
   source can have been loaded in it.

   dbt's adapters for Trino and Redshift delete what a run brings again, and then insert it. The one
   for Athena can only insert, so there `forget` is the statement that deletes, and it comes first.
   Should the run end before the rest is done, the next one begins a moment earlier. #}
{% macro grows(unique_key='known_at', forget='{{ forget_the_last_moment() }}') -%}
    {%- set how = {
        'materialized': 'incremental',
        'incremental_strategy': 'delete+insert',
        'unique_key': unique_key,
        'on_schema_change': 'fail',
    } -%}
    {%- if target.type == 'athena' -%}
        {%- do how.update({'incremental_strategy': 'append', 'pre_hook': forget}) -%}
    {%- endif -%}
    {{ return(how) }}
{%- endmacro %}

{% macro forget_the_last_moment() -%}
    {% if is_incremental() %}delete from {{ this }} where known_at >= {{ last_known() }}{% endif %}
{%- endmacro %}


{# How far the table that is being built goes.

   This is a value and not a subquery, so that an engine can leave out files without opening them. #}
{% macro last_known() -%}
    {{ return(_asked_for("select max(known_at) from " ~ this if is_incremental() else none)) }}
{%- endmacro %}


{# The midnight that begins the first day about which something has become known since then. #}
{% macro first_day_with_news(table, happened_at, since) -%}
    {% set midnight = beginning_of(day_of('min(' ~ happened_at ~ ')')) %}
    {{ return(_asked_for(
        "select " ~ midnight ~ " from " ~ table ~ " where _known_from >= " ~ since if is_incremental() else none
    )) }}
{%- endmacro %}


{# Deletes the days about which something has become known since then. They are made again. #}
{% macro forget_the_days_with_news(table, happened_at) -%}
    {% if is_incremental() -%}
        delete from {{ this }} where day in (
            select {{ day_of(happened_at) }} from {{ source('history', table) }}
            where _known_from >= {{ last_known() }}
        )
    {%- endif %}
{%- endmacro %}


{# The moment that the query returns, written down. Without a query, or without an answer, one from
   before everything. #}
{% macro _asked_for(query) -%}
    {% if execute and query is not none %}
        {% set found = run_query(query).columns[0].values()[0] %}
        {% if found is not none %}
            {# Python takes a time without a zone for one of the machine it runs on. #}
            {% if found.tzinfo is not none %}{% set found = found.astimezone(modules.pytz.utc) %}{% endif %}
            {{ return(utc(found.strftime('%Y-%m-%d %H:%M:%S.%f'))) }}
        {% endif %}
    {% endif %}
    {{ return(utc('1970-01-01 00:00:00.000000')) }}
{%- endmacro %}


{# The configuration of a view of the lake's tables. Redshift allows a view of tables outside of it
   only `with no schema binding`. Athena's views cannot have times as exact as ours, so there it is a
   table. #}
{% macro view_of_the_lake() -%}
    {{ return(
        {'materialized': 'table'} if target.type == 'athena'
        else {'materialized': 'view', 'bind': target.type != 'redshift'}
    ) }}
{%- endmacro %}
