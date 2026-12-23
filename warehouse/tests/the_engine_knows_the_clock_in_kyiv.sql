-- The macros in time.sql have a version for each engine, and an engine has time zones of its own.
-- So this asks for the first and the last moment of some days: one in winter, one in summer, and
-- those of 23 and of 25 hours.
{% set days = {
    '2026-01-15': ('2026-01-14 22:00:00.000000', '2026-01-15 22:00:00.000000'),
    '2026-03-29': ('2026-03-28 22:00:00.000000', '2026-03-29 21:00:00.000000'),
    '2026-07-15': ('2026-07-14 21:00:00.000000', '2026-07-15 21:00:00.000000'),
    '2026-10-25': ('2026-10-24 21:00:00.000000', '2026-10-25 22:00:00.000000'),
} %}

with days as (
    {% for day, (begins, ends) in days.items() -%}
    select date '{{ day }}' as day, {{ utc(begins) }} as begins, {{ utc(ends) }} as ends
    {%- if not loop.last %} union all {% endif %}
    {% endfor -%}
)

select *
from days
where {{ beginning_of('day') }} <> begins
    or {{ day_of('begins') }} <> day
    or {{ day_until('ends') }} <> day
    -- What begins a day belongs to it and ends the one before. What ends it begins the next.
    or {{ day_until('begins') }} >= day
    or {{ day_of('ends') }} <= day
