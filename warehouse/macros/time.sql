{# Everything is stored in UTC. A day of business begins at midnight in Kyiv. The engines agree on
   how to get from a moment to its day, and on nothing else. #}

{% macro day_of(moment) -%}
    cast({{ moment }} at time zone '{{ var("time_zone") }}' as date)
{%- endmacro %}


{# The day that a moment ends: midnight belongs to the day before it. #}
{% macro day_until(moment) -%}
    {{ return(adapter.dispatch('day_until')(moment)) }}
{%- endmacro %}

{% macro trino__day_until(moment) -%}
    {{ day_of("(" ~ moment ~ " - interval '0.000001' second)") }}
{%- endmacro %}

{# By the clock on the wall, since DATEADD would make a moment in UTC of one with a time zone. #}
{% macro redshift__day_until(moment) -%}
    cast(dateadd(microsecond, -1, {{ moment }} at time zone '{{ var("time_zone") }}') as date)
{%- endmacro %}


{# The midnight that begins a day. #}
{% macro beginning_of(day) -%}
    {{ return(adapter.dispatch('beginning_of')(day)) }}
{%- endmacro %}

{% macro trino__beginning_of(day) -%}
    cast(with_timezone(cast({{ day }} as timestamp(6)), '{{ var("time_zone") }}') as timestamp(6) with time zone)
        at time zone 'UTC'
{%- endmacro %}

{% macro redshift__beginning_of(day) -%}
    cast({{ day }} as timestamp) at time zone '{{ var("time_zone") }}'
{%- endmacro %}


{# A moment that does not come. #}
{% macro never() -%}
    {{ utc('9999-01-01 00:00:00.000000') }}
{%- endmacro %}

{# A moment in UTC, written down. #}
{% macro utc(text) -%}
    {{ return(adapter.dispatch('utc')(text)) }}
{%- endmacro %}

{% macro trino__utc(text) -%}
    timestamp '{{ text }} UTC'
{%- endmacro %}

{% macro redshift__utc(text) -%}
    timestamptz '{{ text }}+00'
{%- endmacro %}
