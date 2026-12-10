{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='grid_balance_sk',
        on_schema_change='fail',
    )
}}

{#- Incremental runs rebuild the last 2 days, because SMARD corrects recent values.
    After a backfill, rebuild from an older date with: --vars '{reprocess_from: 2026-12-01}' -#}
{% set lookback %}
    {% if is_incremental() and var('reprocess_from', none) %}
        where interval_date >= cast('{{ var("reprocess_from") }}' as date)
    {% elif is_incremental() %}
        where interval_date >= (select date_sub(max(t.interval_date), 2) from {{ this }} as t)
    {% endif %}
{% endset %}

with generation as (
    select
        transmission_zone,
        interval_start_utc,
        interval_date,
        sum(generation_mwh) as total_generation_mwh,
        sum(case when is_renewable then generation_mwh else 0 end) as renewable_mwh,
        -- MWh x g/kWh = kg CO2
        sum(generation_mwh * g_co2eq_per_kwh) as co2_kg,
        sum(case when g_co2eq_per_kwh is not null then generation_mwh end) as co2_counted_mwh
    from {{ ref('int_generation_unpivoted') }}
    {{ lookback }}
    group by transmission_zone, interval_start_utc, interval_date
),

load_and_price as (
    select
        transmission_zone,
        interval_start_utc,
        grid_load_mwh,
        day_ahead_price_eur_mwh
    from {{ ref('stg_smard__generation') }}
    {{ lookback }}
),

zones as (
    select * from {{ ref('dim_transmission_zones') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['generation.transmission_zone', 'generation.interval_start_utc']) }}
        as grid_balance_sk,
    zones.zone_sk,
    generation.transmission_zone,
    generation.interval_start_utc,
    generation.interval_date,
    cast(generation.total_generation_mwh as double) as total_generation_mwh,
    cast(generation.renewable_mwh as double) as renewable_mwh,
    cast(
        round(100.0 * generation.renewable_mwh / nullif(generation.total_generation_mwh, 0), 2) as double
    ) as renewable_share_pct,
    cast(round(generation.co2_kg / nullif(generation.co2_counted_mwh, 0), 1) as double) as co2_intensity_g_per_kwh,
    cast(load_and_price.grid_load_mwh as double) as grid_load_mwh,
    cast(load_and_price.day_ahead_price_eur_mwh as double) as day_ahead_price_eur_mwh,
    coalesce(load_and_price.day_ahead_price_eur_mwh < 0, false) as is_negative_price_window
from generation
inner join zones
    on generation.transmission_zone = zones.transmission_zone
left join load_and_price
    on
        generation.transmission_zone = load_and_price.transmission_zone
        and generation.interval_start_utc = load_and_price.interval_start_utc
where generation.total_generation_mwh is not null
