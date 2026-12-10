{{ config(materialized='view') }}

-- Grid conditions and EV charging side by side per zone and quarter-hour.
-- A view, so late EV events show up here as soon as the fact table has them.
with grid as (
    select * from {{ ref('fct_grid_balance_15min') }}
),

ev as (
    select
        zone_sk,
        interval_start_utc,
        count(*) as ev_session_count,
        sum(mwh_delivered) as ev_load_mwh,
        count(distinct user_pseudo_id) as ev_unique_drivers
    from {{ ref('fct_ev_charging_sessions') }}
    group by zone_sk, interval_start_utc
)

select
    grid.grid_balance_sk,
    grid.zone_sk,
    grid.transmission_zone,
    grid.interval_start_utc,
    grid.interval_date,
    grid.renewable_share_pct,
    grid.co2_intensity_g_per_kwh,
    grid.grid_load_mwh,
    grid.day_ahead_price_eur_mwh,
    grid.is_negative_price_window,
    coalesce(ev.ev_session_count, 0) as ev_session_count,
    coalesce(ev.ev_load_mwh, 0) as ev_load_mwh,
    coalesce(ev.ev_unique_drivers, 0) as ev_unique_drivers
from grid
left join ev
    on
        grid.zone_sk = ev.zone_sk
        and grid.interval_start_utc = ev.interval_start_utc
