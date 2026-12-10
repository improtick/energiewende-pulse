{{ config(severity='warn') }}

-- Anomaly check: a zone whose daily EV energy is more than 5x or less than 1/5 of its average over the
-- previous 7 days. Warns instead of failing, because a real event (holiday, outage) can cause it.
with daily as (
    select
        transmission_zone,
        event_date,
        sum(kwh_delivered) as kwh
    from {{ ref('fct_ev_charging_sessions') }}
    group by transmission_zone, event_date
),

with_baseline as (
    select
        transmission_zone,
        event_date,
        kwh,
        avg(kwh) over (
            partition by transmission_zone order by event_date rows between 7 preceding and 1 preceding
        ) as baseline_kwh
    from daily
)

select
    transmission_zone,
    event_date,
    kwh,
    baseline_kwh
from with_baseline
where
    baseline_kwh is not null
    and (kwh > 5 * baseline_kwh or kwh < baseline_kwh / 5)
