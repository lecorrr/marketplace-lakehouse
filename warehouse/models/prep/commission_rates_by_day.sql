-- Which rate a category had on each day of sales, and when it was taken for the right one. A rate
-- holds from its first day until a later one. It is entered days before it begins or after, and it
-- can be corrected or taken back. So of the rates that were known at some moment, the one that had
-- begun last is right, and that is looked at again for every moment at which any of them changed.
{{ config(**view_of_the_lake()) }}

with known as (
    {{ known('commission_rates') }}
),

rates as (
    -- `percent` is a word of Redshift's own.
    select category_id, "percent" as commission_percent, valid_from, known_from, known_to from known
),

days as (
    select distinct {{ day_of('placed_at') }} as day from {{ source('history', 'orders') }}
),

begun as (
    select
        days.day, rates.category_id, rates.commission_percent, rates.valid_from,
        rates.known_from, rates.known_to
    from days
    inner join rates on rates.valid_from <= days.day
),

moments as (
    select day, category_id, known_from as moment from begun
    union
    select day, category_id, known_to from begun
),

spans as (
    select
        day, category_id, moment as known_from,
        lead(moment) over (partition by day, category_id order by moment) as known_to
    from moments
),

in_force as (
    select
        spans.day, spans.category_id, begun.commission_percent, spans.known_from, spans.known_to,
        row_number() over (
            partition by spans.day, spans.category_id, spans.known_from order by begun.valid_from desc
        ) as place
    from spans
    inner join begun
        on begun.day = spans.day and begun.category_id = spans.category_id
        and begun.known_from <= spans.known_from and begun.known_to > spans.known_from
)

select
    day, category_id, commission_percent,
    {{ stored('known_from') }} as known_from, {{ stored('known_to') }} as known_to
from in_force
where place = 1
