-- One row per zone, quarter-hour and energy source, with that source's CO2 factor.
with generation as (
    select * from {{ ref('stg_smard__generation') }}
),

co2_factors as (
    select * from {{ ref('co2_emission_factors') }}
),

unpivoted as (
    select
        transmission_zone,
        interval_start_utc,
        interval_date,
        source_column,
        generation_mwh
    from generation
        unpivot (
            generation_mwh for source_column in (
                biomass_mwh, hydro_mwh, wind_offshore_mwh, wind_onshore_mwh, solar_mwh, other_renewable_mwh,
                nuclear_mwh, lignite_mwh, hard_coal_mwh, natural_gas_mwh, pumped_storage_mwh, other_conventional_mwh
            )
        )
)

select
    unpivoted.transmission_zone,
    unpivoted.interval_start_utc,
    unpivoted.interval_date,
    co2_factors.energy_source,
    co2_factors.is_renewable,
    unpivoted.generation_mwh,
    co2_factors.g_co2eq_per_kwh
from unpivoted
inner join co2_factors
    on unpivoted.source_column = concat(co2_factors.energy_source, '_mwh')
