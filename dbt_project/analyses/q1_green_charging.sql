-- Q1: How green was the power when EVs charged, per zone?
-- Compares the plain average renewable share with the share weighted by EV energy.
select
    transmission_zone,
    sum(ev_session_count) as sessions,
    round(sum(ev_load_mwh), 3) as ev_load_mwh,
    round(avg(renewable_share_pct), 1) as avg_renewable_share_pct,
    round(sum(renewable_share_pct * ev_load_mwh) / nullif(sum(ev_load_mwh), 0), 1) as ev_weighted_renewable_share_pct,
    round(sum(co2_intensity_g_per_kwh * ev_load_mwh), 1) as ev_co2_kg  -- g/kWh x MWh = kg
from {{ ref('rpt_charging_vs_grid_15min') }}
group by transmission_zone
order by ev_weighted_renewable_share_pct desc
