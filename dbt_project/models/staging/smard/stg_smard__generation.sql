with source as (
    select * from {{ source('smard', 'smard_generation') }}
)

select
    transmission_zone,
    interval_start_utc,
    data_date as interval_date,
    biomass_mwh,
    hydro_mwh,
    wind_offshore_mwh,
    wind_onshore_mwh,
    solar_mwh,
    other_renewable_mwh,
    nuclear_mwh,
    lignite_mwh,
    hard_coal_mwh,
    natural_gas_mwh,
    pumped_storage_mwh,
    other_conventional_mwh,
    grid_load_mwh,
    day_ahead_price_eur_mwh,
    processed_at
from source
