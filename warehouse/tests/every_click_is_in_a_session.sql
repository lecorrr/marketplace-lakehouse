with clicks as (
    select {{ day_of('happened_at') }} as day, count(*) as events
    from {{ source('history', 'clicks') }}
    group by {{ day_of('happened_at') }}
),

sessions as (
    select day, sum(events) as events from {{ ref('fct_sessions') }} group by day
)

select clicks.day, clicks.events, sessions.events as in_sessions
from clicks
full outer join sessions on sessions.day = clicks.day
where coalesce(clicks.events, 0) <> coalesce(sessions.events, 0)
