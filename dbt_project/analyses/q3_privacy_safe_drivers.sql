-- Q3: Charging behaviour without personal data. Pseudonyms link one driver's sessions without revealing
-- who it is, and groups of fewer than 10 drivers are suppressed so nobody can be singled out.
with per_driver as (
    select
        transmission_zone,
        user_pseudo_id,
        count(*) as sessions,
        sum(kwh_delivered) as kwh
    from {{ ref('fct_ev_charging_sessions') }}
    group by transmission_zone, user_pseudo_id
)

select
    transmission_zone,
    case
        when sessions = 1 then '1 session'
        when sessions <= 3 then '2-3 sessions'
        else '4+ sessions'
    end as driver_segment,
    count(*) as drivers,
    round(avg(kwh), 1) as avg_kwh_per_driver
from per_driver
group by transmission_zone, driver_segment
having count(*) >= 10
order by transmission_zone, driver_segment
