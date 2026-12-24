{# Everything is stored in UTC. A day of business begins at midnight in Kyiv.

   On Trino a moment has a zone. On Redshift it is a TIMESTAMP and has none: that is how Redshift
   shows the times in the lake's tables, and it stores none of its own in another way. So there
   `at time zone` would say in which zone a time was meant, where Trino's says in which it is
   wanted. No model uses it, only the macros here do.

   Athena is made from Trino, and not from its latest version. In the lake's tables it finds times
   with a zone, but it cannot write any. So the tables that dbt makes there have moments without
   one. Where Athena wants a zone it takes them for times in UTC, and that is what they are. #}


{# A moment on its way into a table. #}
{% macro stored(moment) -%}
    {{ return(adapter.dispatch('stored')(moment)) }}
{%- endmacro %}

{% macro default__stored(moment) -%}
    {{ moment }}
{%- endmacro %}

{% macro athena__stored(moment) -%}
    cast({{ moment }} at time zone 'UTC' as timestamp(6))
{%- endmacro %}


{# The day of a moment. #}
{% macro day_of(moment) -%}
    {{ return(adapter.dispatch('day_of')(moment)) }}
{%- endmacro %}

{% macro trino__day_of(moment) -%}
    cast({{ moment }} at time zone '{{ var("time_zone") }}' as date)
{%- endmacro %}

{% macro athena__day_of(moment) -%}
    cast({{ moment }} at time zone '{{ _old_name_of_the_zone() }}' as date)
{%- endmacro %}

{% macro redshift__day_of(moment) -%}
    cast({{ _in_kyiv(moment) }} as date)
{%- endmacro %}


{# The day that a moment ends: midnight belongs to the day before it. #}
{% macro day_until(moment) -%}
    {{ return(adapter.dispatch('day_until')(moment)) }}
{%- endmacro %}

{% macro trino__day_until(moment) -%}
    {{ day_of("(" ~ moment ~ " - interval '0.000001' second)") }}
{%- endmacro %}

{# Its intervals know nothing shorter than a millisecond. #}
{% macro athena__day_until(moment) -%}
    {%- set day = day_of(moment) -%}
    date_add('day', case when {{ moment }} = {{ beginning_of(day) }} then -1 else 0 end, {{ day }})
{%- endmacro %}

{% macro redshift__day_until(moment) -%}
    cast(dateadd(microsecond, -1, {{ _in_kyiv(moment) }}) as date)
{%- endmacro %}


{# The midnight that begins a day. #}
{% macro beginning_of(day) -%}
    {{ return(adapter.dispatch('beginning_of')(day)) }}
{%- endmacro %}

{% macro trino__beginning_of(day) -%}
    cast(with_timezone(cast({{ day }} as timestamp(6)), '{{ var("time_zone") }}') as timestamp(6) with time zone)
        at time zone 'UTC'
{%- endmacro %}

{% macro athena__beginning_of(day) -%}
    with_timezone(cast({{ day }} as timestamp(6)), '{{ _old_name_of_the_zone() }}') at time zone 'UTC'
{%- endmacro %}

{% macro redshift__beginning_of(day) -%}
    convert_timezone('{{ _old_name_of_the_zone() }}', 'UTC', cast({{ day }} as timestamp))
{%- endmacro %}


{# If no more than so many minutes are between two moments. Redshift has a function for the
   difference, and does not say what it makes of an interval. In Athena a difference has only whole
   milliseconds. #}
{% macro within_minutes(earlier, later, minutes) -%}
    {{ return(adapter.dispatch('within_minutes')(earlier, later, minutes)) }}
{%- endmacro %}

{% macro trino__within_minutes(earlier, later, minutes) -%}
    {{ later }} - {{ earlier }} <= interval '{{ minutes }}' minute
{%- endmacro %}

{% macro athena__within_minutes(earlier, later, minutes) -%}
    {{ later }} <= date_add('minute', {{ minutes }}, {{ earlier }})
{%- endmacro %}

{% macro redshift__within_minutes(earlier, later, minutes) -%}
    datediff(microsecond, {{ earlier }}, {{ later }}) <= {{ minutes * 60 * 1000000 }}
{%- endmacro %}


{# A moment that does not come. #}
{% macro never() -%}
    {{ utc('9999-01-01 00:00:00.000000') }}
{%- endmacro %}

{# A moment in UTC, written down. #}
{% macro utc(text) -%}
    {{ return(adapter.dispatch('utc')(text)) }}
{%- endmacro %}

{% macro default__utc(text) -%}
    timestamp '{{ text }} UTC'
{%- endmacro %}

{% macro redshift__utc(text) -%}
    timestamp '{{ text }}'
{%- endmacro %}


{# What a clock in Kyiv shows, on Redshift. The cast changes nothing, unless a later version of
   Redshift gives the lake's times a zone. Then it takes it away again. #}
{% macro _in_kyiv(moment) -%}
    convert_timezone('UTC', '{{ _old_name_of_the_zone() }}', cast({{ moment }} as timestamp))
{%- endmacro %}

{# The database that everybody takes the time zones from has had the city's name in Ukrainian only
   since 2022. Athena's list has the old spelling alone. AWS does not say which zones Redshift
   knows, and the old spelling is in every version. #}
{% macro _old_name_of_the_zone() -%}
    {{ return(var('time_zone') | replace('Kyiv', 'Kiev')) }}
{%- endmacro %}
