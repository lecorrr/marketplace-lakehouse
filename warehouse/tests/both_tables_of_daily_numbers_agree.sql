-- When the last thing became known at a midnight, the numbers known now are those of that morning.
select * from {{ ref('daily_numbers') }}
where known_at in (select known_at from {{ ref('mornings') }})
except
select * from {{ ref('daily_numbers_as_known') }}
