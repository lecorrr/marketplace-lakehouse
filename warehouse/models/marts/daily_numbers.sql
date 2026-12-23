-- One row for every day that is over, with its numbers as they are known now.
with asked as (
    select mornings.day, last_moment.known_at
    from {{ ref('mornings') }} as mornings
    cross join ({{ last_moment() }}) as last_moment
)

{{ numbers_as_known('asked') }}
