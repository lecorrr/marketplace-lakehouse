-- The numbers of every day on every morning since: what a report would have said then. What was
-- known on a morning never changes, so a run adds the mornings since the last one.
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='known_at',
    on_schema_change='fail'
) }}
{% set since = last_known() %}

with asked as (
    select days.day, mornings.known_at
    from {{ ref('mornings') }} as mornings
    inner join {{ ref('mornings') }} as days on days.day <= mornings.day
    where mornings.known_at >= {{ since }}
)

{{ numbers_as_known('asked') }}
