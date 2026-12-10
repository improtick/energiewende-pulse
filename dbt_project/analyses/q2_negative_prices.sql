-- Q2: When were prices lowest, and how much charging fell into the cheapest quarter-hours?
-- (Negative prices are rare in winter, so this also ranks the cheapest 10% of each day.)
with ranked as (
    select
        *,
        percent_rank() over (partition by interval_date order by day_ahead_price_eur_mwh) as price_rank
    from {{ ref('rpt_charging_vs_grid_15min') }}
)

select
    interval_date,
    transmission_zone,
    count_if(is_negative_price_window) as negative_price_quarter_hours,
    round(min(day_ahead_price_eur_mwh), 2) as lowest_price_eur_mwh,
    round(sum(case when price_rank <= 0.1 then ev_load_mwh else 0 end), 3) as ev_mwh_in_cheapest_10pct,
    round(
        100.0 * sum(case when price_rank <= 0.1 then ev_load_mwh else 0 end) / nullif(sum(ev_load_mwh), 0), 1
    ) as pct_of_daily_ev_load_in_cheapest_10pct
from ranked
group by interval_date, transmission_zone
order by interval_date, transmission_zone
